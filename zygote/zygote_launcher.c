#define _GNU_SOURCE
#include <errno.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <unistd.h>

/*
 * zygote_launcher:
 *   Establishes the static isolation walls ONCE before booting the warm Python Zygote:
 *     1. CLONE_NEWNET: Permanently airgaps the Zygote and all future forked children.
 *     2. CLONE_NEWNS + MS_PRIVATE: Private mount table.
 *     3. Bind-mounts <rootfs> as strictly read-only (MS_RDONLY).
 *     4. Bind-mounts <zygote_dir> read-only at <rootfs>/mnt (detached per-child before user code).
 *     5. chroot(<rootfs>) + chdir("/").
 *     6. Clamps OpenBLAS/OpenMP/MKL threads to 1 (prevents fork() deadlocks & RLIMIT_AS exhaustion).
 *     7. execv("/usr/local/bin/python3", ["-u", "/mnt/zygote_daemon.py"]).
 */
int main(int argc, char *argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <rootfs_path> <zygote_dir>\n", argv[0]);
        return 1;
    }

    const char *rootfs = argv[1];
    const char *zygote_dir = argv[2];

    /* makes a new network namespace and a new private mount space ..*/
    if (unshare(CLONE_NEWNET | CLONE_NEWNS) != 0) {
        perror("zygote_launcher: unshare(CLONE_NEWNET | CLONE_NEWNS)");
        return 2;
    }

    /* Prevent mount changes from leaking back to the host/container */
    /*basically prevents any mounts / unmounts i do further down doesnt reflect in the container's filesystem*/
    if (mount(NULL, "/", NULL, MS_REC | MS_PRIVATE, NULL) != 0) {
        perror("zygote_launcher: mount MS_PRIVATE");
        return 3;
    }

    /*Bind-mount rootfs onto itself so we can remount it read-only */
    // bind the rootfs as read only .
    if (mount(rootfs, rootfs, NULL, MS_BIND | MS_REC, NULL) != 0) {
        perror("zygote_launcher: bind mount rootfs");
        return 4;
    }

    /*bind-mount zygote directory read-only onto <rootfs>/mnt */
    char mnt_target[4096];
    snprintf(mnt_target, sizeof(mnt_target), "%s/mnt", rootfs);
    /*write a fromatted string in char buffer [] */ 
    if (mount(zygote_dir, mnt_target, NULL, MS_BIND, NULL) != 0) {
        perror("zygote_launcher: bind mount zygote_dir to /mnt");
        return 5;
    }
    if (mount(NULL, mnt_target, NULL, MS_BIND | MS_REMOUNT | MS_RDONLY, NULL) != 0) {
        perror("zygote_launcher: remount /mnt read-only");
        return 6;
    }

    /*remount rootfs strictly read-only */
    if (mount(NULL, rootfs, NULL, MS_BIND | MS_REMOUNT | MS_RDONLY, NULL) != 0) {
        perror("zygote_launcher: remount rootfs read-only");
        return 7;
    }

    // sets the rootfs as root for the zygote process which we fork and apply per job measures . 
    if (chroot(rootfs) != 0) {
        perror("zygote_launcher: chroot");
        return 8;
    }
    if (chdir("/") != 0) {
        perror("zygote_launcher: chdir /");
        return 9;
    }

    /*Clamp multi-threaded linear algebra libraries before Python boots (to prevent RLIMIT_AS voilation..)*/
    setenv("OPENBLAS_NUM_THREADS", "1", 1);
    setenv("OMP_NUM_THREADS", "1", 1);
    setenv("MKL_NUM_THREADS", "1", 1);
    setenv("NUMEXPR_NUM_THREADS", "1", 1);
    setenv("VECLIB_MAXIMUM_THREADS", "1", 1);
    setenv("PYTHONUNBUFFERED", "1", 1);

    /* run the zygote daemon once the above measures are applied for the zygote process. all forked process (jobs) inherit these.*/
    // load numpy and other common libs in this python process.
    char *py_argv[] = {
        "/usr/local/bin/python3",
        "-u",
        "/mnt/zygote_daemon.py",
        NULL
    };
    execv("/usr/local/bin/python3", py_argv);
    perror("zygote_launcher: execv python3");
    return 10;
}
