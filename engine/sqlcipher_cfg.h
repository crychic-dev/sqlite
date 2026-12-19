/* SQLCipher additions. */
#define SQLITE_HAS_CODEC 1
#define SQLITE_EXTRA_INIT sqlcipher_extra_init
#define SQLITE_EXTRA_INIT_MUTEXED sqlcipher_extra_init
#define SQLITE_EXTRA_SHUTDOWN sqlcipher_extra_shutdown
#define SQLITE_TEMP_STORE 2
#define SQLCIPHER_CRYPTO_CUSTOM sqlcipher_go_setup
#define OMIT_MEMLOCK 1
#define SQLCIPHER_OMIT_LOG_DEVICE 1
#define SQLCIPHER_OMIT_LOG 1

/* The little of stdio and stdlib SQLCipher's logging, profiling and legacy
   migration reach for. The engine has no files of its own: logging is off
   (SQLCIPHER_OMIT_LOG), cipher_profile cannot open a file, and the in-place
   migration of SQLCipher 1-3 databases cannot rename one. */
typedef struct sqlcipher_FILE FILE;
#define stderr ((FILE *)0)
#define stdout ((FILE *)0)
static int fprintf(FILE *f, const char *fmt, ...) { (void)f; (void)fmt; return 0; }
static FILE *fopen(const char *p, const char *m) { (void)p; (void)m; return 0; }
static int fclose(FILE *f) { (void)f; return 0; }
static int rename(const char *a, const char *b) { (void)a; (void)b; return -1; }
static int atexit(void (*fn)(void)) { (void)fn; return 0; }
static int atoi(const char *s) {
  int n = 0, neg = 0;
  while (*s == ' ' || *s == '\t') s++;
  if (*s == '-' || *s == '+') neg = *s++ == '-';
  while (*s >= '0' && *s <= '9') n = n * 10 + (*s++ - '0');
  return neg ? -n : n;
}
