#pragma once

#include <mbedtls/ctr_drbg.h>
#include <mbedtls/entropy.h>
#include <mbedtls/pk.h>
#include <mbedtls/ssl.h>
#include <mbedtls/net_sockets.h>
#include <mbedtls/x509_crt.h>
#include <libstuff/STCPManager.h>
#include <memory>
#include <string>

using namespace std;
class SFastBuffer;

class SSSLState {
public:
    // socket must be a valid, connected fd created elsewhere. This object closes it once construction succeeds.
    SSSLState(const string& hostname, int socket, const shared_ptr<const STCPManager::MTLSConnection>& connection = nullptr);
    ~SSSLState();

    static void initConfig();
    static void freeConfig();

    int send(const char* buffer, int length);
    int send(const SFastBuffer& buffer);
    bool sendConsume(SFastBuffer& sendBuffer);
    int recv(char* buffer, int length);
    bool recvAppend(SFastBuffer& recvBuffer);

    bool isHandshakeComplete();

    // Advances the handshake. Returns true when it is waiting for the socket to become writable.
    bool continueHandshake();

private:
    mbedtls_ssl_context _ssl;
    mbedtls_net_context _netContext;

    void _initialize(const string& hostname, int socket, const shared_ptr<const STCPManager::MTLSConnection>& connection);
    void _initializeMTLS(const STCPManager::MTLSConnection& connection);
    void _free();

    mbedtls_ssl_config _connectionConfig;
    mbedtls_x509_crt _clientCertificate;
    mbedtls_pk_context _clientPrivateKey;

    static mbedtls_entropy_context _ec;
    static mbedtls_ctr_drbg_context _ctr_drbg;
    static mbedtls_ssl_config _conf;
    static mbedtls_x509_crt _cacert;
};
