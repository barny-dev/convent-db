#define _GNU_SOURCE
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <limits.h>

/* Negative errno is returned immediately, before the runtime can change it. */
int cv_open(const char *p, int mode) {
 int flags = O_CLOEXEC | (mode == 0 ? O_RDONLY : O_RDWR);
 if (mode == 2) flags |= O_CREAT | O_EXCL;
 if (mode == 3) flags |= O_CREAT;
 int fd; do { fd = open(p, flags, 0600); } while (fd < 0 && errno == EINTR);
 return fd < 0 ? -errno : fd;
}
int cv_close(int fd) { int r = close(fd); return r < 0 ? -errno : 0; }
int cv_lock(int fd) { int r; do { r = flock(fd, LOCK_EX | LOCK_NB); } while (r < 0 && errno == EINTR); return r < 0 ? -errno : 0; }
int64_t cv_read(int fd, void *b, size_t n, int64_t off) { ssize_t r; do { r = pread(fd,b,n,(off_t)off); } while (r < 0 && errno == EINTR); return r < 0 ? -errno : r; }
int64_t cv_write(int fd, const void *b, size_t n, int64_t off) { ssize_t r; do { r = pwrite(fd,b,n,(off_t)off); } while (r < 0 && errno == EINTR); return r < 0 ? -errno : r; }
int cv_size(int fd, int64_t *size) { struct stat s; if (fstat(fd,&s)<0) return -errno; *size=s.st_size; return 0; }
int cv_truncate(int fd, int64_t size) { int r; do { r=ftruncate(fd,(off_t)size); } while (r<0 && errno==EINTR); return r<0 ? -errno : 0; }
int cv_sync(int fd) { int r; do { r=fsync(fd); } while (r<0 && errno==EINTR); return r<0 ? -errno : 0; }
int cv_parent_sync(const char *p) {
 char *copy=strdup(p); if (!copy) return -ENOMEM;
 char *slash=strrchr(copy,'/');
 if (!slash) { free(copy); return -EINVAL; }
 if (slash==copy) slash[1]='\0'; else *slash='\0';
 int fd; do { fd=open(copy,O_RDONLY|O_DIRECTORY|O_CLOEXEC); } while(fd<0 && errno==EINTR);
 free(copy); if(fd<0) return -errno;
 int r=cv_sync(fd); int c=cv_close(fd); return r<0 ? r : c;
}
int cv_rename(const char *a, const char *b, int replace) {
 int r = replace ? rename(a,b) : renameat2(AT_FDCWD,a,AT_FDCWD,b,RENAME_NOREPLACE);
 if (r<0) return -errno;
 return cv_parent_sync(b);
}
int cv_remove(const char *p, int dir) {
 int r=dir ? rmdir(p) : unlink(p);
 if (r<0 && errno != ENOENT) return -errno;
 return cv_parent_sync(p);
}
int cv_mkdir(const char *p) { if (mkdir(p,0700)<0) return -errno; return cv_parent_sync(p); }
int cv_err_kind(int e) {
 if(e==ENOENT) return 1;
 if(e==EEXIST) return 2;
 if(e==EACCES || e==EPERM) return 3;
 if(e==ENOSPC || e==EDQUOT) return 4;
 if(e==EINVAL || e==ENAMETOOLONG || e==EOVERFLOW) return 5;
 if(e==ENOSYS || e==EOPNOTSUPP) return 6;
 if(e==EWOULDBLOCK) return 7;
 return 0;
}
