#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <linux/audit.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <sched.h>
#include <signal.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mount.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>

#if defined(__aarch64__)
#define EXPECTED_AUDIT_ARCH AUDIT_ARCH_AARCH64
#elif defined(__x86_64__)
#define EXPECTED_AUDIT_ARCH AUDIT_ARCH_X86_64
#else
#error "Unsupported architecture for Zygote Seccomp-BPF filter"
#endif

/*
 * Spawns a child process using raw SYS_clone with child_stack=0 (fork semantics)
 * inside fresh PID, Mount, IPC, and UTS namespaces.
 *
 * Returns:
 *   0 in the child process (PID 1 in its new PID namespace)
 *  >0 (child PID in parent's namespace) in the parent
 *  -1 on error (errno set)
 */
pid_t spawn_isolated_child(void) {
    unsigned long flags =
        CLONE_NEWPID | CLONE_NEWNS | CLONE_NEWIPC | CLONE_NEWUTS | SIGCHLD;
    return (pid_t)syscall(SYS_clone, flags, 0, 0, 0, 0);
}

/*
 * Closes all file descriptors >= 3 to guarantee the child cannot access
 * the Zygote's broker control pipes or any sibling job's pipes.
 */
static void close_extra_fds(void) {
#ifdef SYS_close_range
    if (syscall(SYS_close_range, 3U, ~0U, 0U) == 0) {
        return;
    }
#endif
    /*
    here when we run sys_clone all open file ds of the parent process are duplicated into the child process . so if we do not close some of the file descriptors then a job B can read and write to pipes belnging to the parent and job A.     
    On older kernels this syscall prolly wont be there so we default to a for loop to manually close the file descriptors. But if the open FDs number is large then this becomes a stalling point (100s ms) . 

    but unless we r running millions of concurrent jobs this shouldnt be a very big issue.. 
    */
    long max_fd = sysconf(_SC_OPEN_MAX);
    if (max_fd < 0 || max_fd > 4096) {
        max_fd = 4096;
    }
    for (int fd = 3; fd < (int)max_fd; fd++) {
        close(fd);
    }
}

/*
 * Installs Seccomp-BPF filter blocking dangerous syscalls with EPERM (errno 1),
 * matching policies/sandbox.policy:
 *   unshare, ptrace, bpf, keyctl, process_vm_readv, process_vm_writev
 */
static int install_seccomp_filter(void) {
    if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0) {
        return -1;
    }

    struct sock_filter filter[] = {
        /* 0. Validate CPU architecture */
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, (offsetof(struct seccomp_data, arch))),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, EXPECTED_AUDIT_ARCH, 1, 0),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_KILL_PROCESS),

        /* 3. Load syscall number */
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, (offsetof(struct seccomp_data, nr))),

        /* 4..9. Deny dangerous syscalls with ERRNO(EPERM) */
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_unshare, 6, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_ptrace, 5, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_bpf, 4, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_keyctl, 3, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_process_vm_readv, 2, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_process_vm_writev, 1, 0),

        /* 10. Default: ALLOW */
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),

        /* 11. Denied: return EPERM (errno 1) */
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | (EPERM & SECCOMP_RET_DATA)),
    };

    struct sock_fprog prog = {
        .len = (unsigned short)(sizeof(filter) / sizeof(filter[0])),
        .filter = filter,
    };

    if (prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &prog) != 0) {
        return -1;
    }
    return 0;
}

/*
 * Performs the strict 6-step post-fork lockdown inside the child BEFORE
 * executing a single line of untrusted user code:
 *   1. Redirect stdio to job pipes & close all other inherited FDs
 *   2. Sever mount propagation (MS_PRIVATE), hide /mnt, mount fresh 64MB tmpfs at /tmp
 *   3. Apply POSIX rlimits (RLIMIT_AS, RLIMIT_NPROC, RLIMIT_FSIZE, RLIMIT_CORE)
 *   4. Permanently drop privileges to unique dynamic UID/GID slot
 *   5. Install PR_SET_NO_NEW_PRIVS + Seccomp-BPF filter
 *
 * Returns 0 on success, negative step code on failure.
 */
int lockdown_child(
    int stdin_fd,
    int stdout_fd,
    int stderr_fd,
    unsigned int uid,
    unsigned long long mem_limit_bytes,
    unsigned long long pids_limit,
    unsigned long long fsize_bytes
) {
    /* Step 1: Wire job stdio and close all inherited Zygote/broker FDs */
    /* dup2(newfile , oldfile) atomically duplicates the newfile into the oldfile , dropping it if active*/
    if (dup2(stdin_fd, STDIN_FILENO) < 0) return -11;
    if (dup2(stdout_fd, STDOUT_FILENO) < 0) return -12;
    if (dup2(stderr_fd, STDERR_FILENO) < 0) return -13;
    close_extra_fds();

    /* Step 2: Private mount propagation + hide /mnt + fresh ephemeral /tmp tmpfs */
    if (mount(NULL, "/", NULL, MS_REC | MS_PRIVATE, NULL) != 0) {
        return -21;
    }
    /* Detach /mnt so untrusted code cannot inspect zygote scripts */
    umount2("/mnt", MNT_DETACH);

    if (mount("none", "/tmp", "tmpfs", MS_NOSUID | MS_NODEV, "size=67108864,mode=1777") != 0) {
        return -22;
    }

    /* Set private hostname inside CLONE_NEWUTS */
    if (sethostname("ZYGOTE", 6) != 0) {
        /* non-fatal */
    }

    /* Step 3: POSIX resource limits */
    if (mem_limit_bytes > 0) {
        struct rlimit rl_as = { .rlim_cur = mem_limit_bytes, .rlim_max = mem_limit_bytes };
        if (setrlimit(RLIMIT_AS, &rl_as) != 0) return -31;
    }
    if (pids_limit > 0) {
        struct rlimit rl_nproc = { .rlim_cur = pids_limit, .rlim_max = pids_limit };
        if (setrlimit(RLIMIT_NPROC, &rl_nproc) != 0) return -32;
    }
    if (fsize_bytes > 0) {
        struct rlimit rl_fsize = { .rlim_cur = fsize_bytes, .rlim_max = fsize_bytes };
        if (setrlimit(RLIMIT_FSIZE, &rl_fsize) != 0) return -33;
    }
    struct rlimit rl_core = { .rlim_cur = 0, .rlim_max = 0 };
    if (setrlimit(RLIMIT_CORE, &rl_core) != 0) return -34;

    /* Step 4: Drop privileges permanently to unique dynamic UID/GID slot */
    if (setgroups(0, NULL) != 0) return -41;
    if (setgid((gid_t)uid) != 0) return -42;
    if (setuid((uid_t)uid) != 0) return -43;

    /* Step 5: Seal with NO_NEW_PRIVS + Seccomp-BPF */
    if (install_seccomp_filter() != 0) return -51;

    return 0;
}
