#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/file.h>
#include <sys/types.h>
#include <unistd.h>

/* Capture errno before returning to the Haskell runtime. */
int cv_lock(int fd) {
 int r;
 do { r = flock(fd, LOCK_EX | LOCK_NB); } while (r < 0 && errno == EINTR);
 return r < 0 ? -errno : 0;
}
int64_t cv_read(int fd, void *b, size_t n, int64_t off) {
 ssize_t r;
 do { r = pread(fd, b, n, (off_t)off); } while (r < 0 && errno == EINTR);
 return r < 0 ? -errno : r;
}
int64_t cv_write(int fd, const void *b, size_t n, int64_t off) {
 ssize_t r;
 do { r = pwrite(fd, b, n, (off_t)off); } while (r < 0 && errno == EINTR);
 return r < 0 ? -errno : r;
}
int cv_rename_noreplace(const char *a, const char *b) {
 int r = renameat2(AT_FDCWD, a, AT_FDCWD, b, RENAME_NOREPLACE);
 return r < 0 ? -errno : 0;
}
