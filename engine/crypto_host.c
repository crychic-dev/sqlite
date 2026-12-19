/* SQLCipher provider whose primitives run in Go (internal/csqlite,
   host_sqlcipher): AES-256-CBC, HMAC and PBKDF2 from Go's crypto packages,
   randomness from crypto/rand. */
#ifdef SQLITE_HAS_CODEC
#ifdef SQLCIPHER_CRYPTO_CUSTOM

/* The Go side reads these fields at these offsets. */
struct host_crypto_args {
  const unsigned char *key; /* 0 */
  const unsigned char *in;  /* 8 */
  const unsigned char *in2; /* 16 */
  unsigned char *out;       /* 24 */
  const unsigned char *aux; /* 32: iv or salt */
  int key_sz;               /* 40 */
  int in_sz;                /* 44 */
  int in2_sz;               /* 48 */
  int alg;                  /* 52: algorithm or mode */
  int work;                 /* 56: kdf iterations */
  int out_sz;               /* 60 */
};
int host_sqlcipher(int op, struct host_crypto_args *a);

#define HOST_CRYPTO_RANDOM 1
#define HOST_CRYPTO_HMAC 2
#define HOST_CRYPTO_KDF 3
#define HOST_CRYPTO_CIPHER 4

static int gocrypto_init(void) { return SQLITE_OK; }
static void gocrypto_shutdown(void) {}
static const char *gocrypto_name(void *ctx) { return "go"; }
static const char *gocrypto_version(void *ctx) { return "go-crypto"; }
static int gocrypto_add_random(void *ctx, const void *b, int n) { return SQLITE_OK; }

static int gocrypto_random(void *ctx, void *buf, int n) {
  struct host_crypto_args a = {0};
  a.out = buf; a.out_sz = n;
  return host_sqlcipher(HOST_CRYPTO_RANDOM, &a);
}

static int gocrypto_hmac(void *ctx, int alg, const unsigned char *k, int k_sz,
    const unsigned char *in, int in_sz, const unsigned char *in2, int in2_sz,
    unsigned char *out) {
  struct host_crypto_args a = {0};
  if (in == 0) return SQLITE_ERROR;
  a.key = k; a.key_sz = k_sz; a.in = in; a.in_sz = in_sz;
  a.in2 = in2; a.in2_sz = in2 ? in2_sz : 0; a.out = out; a.alg = alg;
  return host_sqlcipher(HOST_CRYPTO_HMAC, &a);
}

static int gocrypto_kdf(void *ctx, int alg, const unsigned char *pass, int pass_sz,
    const unsigned char *salt, int salt_sz, int work, int key_sz, unsigned char *key) {
  struct host_crypto_args a = {0};
  a.in = pass; a.in_sz = pass_sz; a.aux = salt; a.in2_sz = salt_sz;
  a.work = work; a.out = key; a.out_sz = key_sz; a.alg = alg;
  return host_sqlcipher(HOST_CRYPTO_KDF, &a);
}

static int gocrypto_cipher(void *ctx, int mode, const unsigned char *k, int k_sz,
    const unsigned char *iv, const unsigned char *in, int in_sz, unsigned char *out) {
  struct host_crypto_args a = {0};
  a.key = k; a.key_sz = k_sz; a.aux = iv; a.in = in; a.in_sz = in_sz;
  a.out = out; a.alg = mode;
  return host_sqlcipher(HOST_CRYPTO_CIPHER, &a);
}

static const char *gocrypto_get_cipher(void *ctx) { return "aes-256-cbc"; }
static int gocrypto_key_sz(void *ctx) { return 32; }
static int gocrypto_iv_sz(void *ctx) { return 16; }
static int gocrypto_block_sz(void *ctx) { return 16; }
static int gocrypto_hmac_sz(void *ctx, int alg) {
  switch (alg) {
    case SQLCIPHER_HMAC_SHA1: return 20;
    case SQLCIPHER_HMAC_SHA256: return 32;
    case SQLCIPHER_HMAC_SHA512: return 64;
    default: return 0;
  }
}
static int gocrypto_ctx_init(void **ctx) { *ctx = 0; return SQLITE_OK; }
static int gocrypto_ctx_free(void **ctx) { return SQLITE_OK; }
static int gocrypto_fips_status(void *ctx) { return 0; }

int sqlcipher_go_setup(sqlcipher_provider *p) {
  p->init = gocrypto_init;
  p->shutdown = gocrypto_shutdown;
  p->get_provider_name = gocrypto_name;
  p->add_random = gocrypto_add_random;
  p->random = gocrypto_random;
  p->hmac = gocrypto_hmac;
  p->kdf = gocrypto_kdf;
  p->cipher = gocrypto_cipher;
  p->get_cipher = gocrypto_get_cipher;
  p->get_key_sz = gocrypto_key_sz;
  p->get_iv_sz = gocrypto_iv_sz;
  p->get_block_sz = gocrypto_block_sz;
  p->get_hmac_sz = gocrypto_hmac_sz;
  p->ctx_init = gocrypto_ctx_init;
  p->ctx_free = gocrypto_ctx_free;
  p->fips_status = gocrypto_fips_status;
  p->get_provider_version = gocrypto_version;
  return SQLITE_OK;
}

#endif
#endif
