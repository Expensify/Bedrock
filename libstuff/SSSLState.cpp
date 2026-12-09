#include "SSSLState.h"
#include <arpa/inet.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/x509v3.h>
#include <unistd.h>
#include <libstuff/libstuff.h>
#include <libstuff/SFastBuffer.h>

SSL_CTX* SSSLState::_context = nullptr;

string SSSLState::_popErrorString()
{
    const unsigned long error = ERR_get_error();
    ERR_clear_error();
    if (!error) {
        return "";
    }
    char errorBuffer[256] = {0};
    ERR_error_string_n(error, errorBuffer, sizeof(errorBuffer));
    return errorBuffer;
}

int SSSLState::_refusePassword(char*, int, int, void*)
{
    return 0;
}

void SSSLState::initConfig()
{
    _context = SSL_CTX_new(TLS_client_method());
    if (!_context) {
        STHROW("SSL_CTX_new failed: " + _popErrorString());
    }
    if (SSL_CTX_set_min_proto_version(_context, TLS1_2_VERSION) != 1) {
        STHROW("SSL_CTX_set_min_proto_version failed: " + _popErrorString());
    }

    // SSSLState::send may be retried with a buffer that moved or grew since the attempt that returned "retry".
    SSL_CTX_set_mode(_context, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);

    // Some partner servers still don't support secure renegotiation (RFC 5746). We never renegotiate, so allow them.
    SSL_CTX_set_options(_context, SSL_OP_LEGACY_SERVER_CONNECT);

    // Load environment or OS default (based on Ubuntu) CA certificates for peer verification.
    // NOTE: Environment variable should have a trailing slash.
    const char* envCertPath = getenv("CERT_PATH");
    const string certPath = envCertPath ? envCertPath : "/etc/ssl/certs/";
    const string bundlePath = certPath + "ca-certificates.crt";
    if (SSL_CTX_load_verify_file(_context, bundlePath.c_str()) != 1) {
        SWARN("Failed to load CA certificates from " + bundlePath + ". SSL certificate verification may fail.");
    }
    SSL_CTX_load_verify_dir(_context, certPath.c_str());
    ERR_clear_error();
    SSL_CTX_set_verify(_context, SSL_VERIFY_PEER, nullptr);
}

void SSSLState::freeConfig()
{
    SSL_CTX_free(_context);
    _context = nullptr;
}

SSSLState::SSSLState(const string& hostname, int socket, const shared_ptr<const STCPManager::MTLSConnection>& connection)
    : _ssl(SSL_new(_context)), _socket(socket)
{
    try {
        if (!_ssl) {
            STHROW("SSL_new failed: " + _popErrorString());
        }
        _initialize(hostname);
        if (connection) {
            _initializeMTLS(*connection);
        }
        if (SSL_set_fd(_ssl, socket) != 1) {
            STHROW("SSL_set_fd failed: " + _popErrorString());
        }
        SSL_set_connect_state(_ssl);
    } catch (...) {
        // The caller still owns the fd if construction fails.
        SSL_free(_ssl);
        throw;
    }
}

void SSSLState::_initialize(const string& hostname)
{
    // Hostname here is expected to contain the port. I.e.: expensify.com:443
    // We need to split it into its componenets.
    string domain;
    uint16_t port;
    if (!SParseHost(hostname, domain, port)) {
        STHROW("Invalid host: " + hostname);
    }

    // IP addresses are checked against the certificate's IP entries and never sent as SNI, which only allows DNS names.
    in6_addr address;
    const bool isIPAddress = inet_pton(AF_INET, domain.c_str(), &address) == 1 || inet_pton(AF_INET6, domain.c_str(), &address) == 1;
    if (isIPAddress) {
        if (X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(_ssl), domain.c_str()) != 1) {
            STHROW("X509_VERIFY_PARAM_set1_ip_asc failed: " + _popErrorString());
        }
        return;
    }
    if (SSL_set_tlsext_host_name(_ssl, domain.c_str()) != 1) {
        STHROW("SSL_set_tlsext_host_name failed: " + _popErrorString());
    }
    if (SSL_set1_host(_ssl, domain.c_str()) != 1) {
        STHROW("SSL_set1_host failed: " + _popErrorString());
    }
    SSL_set_hostflags(_ssl, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
}

void SSSLState::_initializeMTLS(const STCPManager::MTLSConnection& connection)
{
    if (connection.allowUntrustedCA) {
        SSL_set_verify(_ssl, SSL_VERIFY_NONE, nullptr);
    } else {
        SSL_set_verify(_ssl, SSL_VERIFY_PEER, nullptr);
    }

    // The first certificate is ours, and any that follow are the chain we send with it.
    const unique_ptr<BIO, void (*)(BIO*)> certificateBuffer(BIO_new_mem_buf(connection.certificate.data(), static_cast<int>(connection.certificate.size())), BIO_free_all);
    const unique_ptr<X509, void (*)(X509*)> certificate(certificateBuffer ? PEM_read_bio_X509(certificateBuffer.get(), nullptr, _refusePassword, nullptr) : nullptr, X509_free);
    if (!certificate || SSL_use_certificate(_ssl, certificate.get()) != 1) {
        STHROW("Failed to load the client certificate: " + _popErrorString());
    }
    while (true) {
        X509* chainCertificate = PEM_read_bio_X509(certificateBuffer.get(), nullptr, _refusePassword, nullptr);
        if (!chainCertificate) {
            if (ERR_GET_REASON(ERR_peek_last_error()) != PEM_R_NO_START_LINE) {
                STHROW("Failed to load the client certificate chain: " + _popErrorString());
            }
            ERR_clear_error();
            break;
        }

        // SSL_add0_chain_cert takes ownership of the certificate when it succeeds.
        if (SSL_add0_chain_cert(_ssl, chainCertificate) != 1) {
            X509_free(chainCertificate);
            STHROW("Failed to load the client certificate chain: " + _popErrorString());
        }
    }

    const unique_ptr<BIO, void (*)(BIO*)> keyBuffer(BIO_new_mem_buf(connection.privateKey.data(), static_cast<int>(connection.privateKey.size())), BIO_free_all);
    const unique_ptr<EVP_PKEY, void (*)(EVP_PKEY*)> privateKey(keyBuffer ? PEM_read_bio_PrivateKey(keyBuffer.get(), nullptr, _refusePassword, nullptr) : nullptr, EVP_PKEY_free);
    if (!privateKey || SSL_use_PrivateKey(_ssl, privateKey.get()) != 1) {
        STHROW("Failed to load the client private key: " + _popErrorString());
    }
    if (SSL_check_private_key(_ssl) != 1) {
        STHROW("The client private key doesn't match its certificate: " + _popErrorString());
    }
}

SSSLState::~SSSLState()
{
    // This object owns the socket once construction succeeds, so closing it here is required, not a double close.
    SSL_free(_ssl);
    close(_socket);
}

bool SSSLState::isHandshakeComplete()
{
    return SSL_is_init_finished(_ssl);
}

bool SSSLState::continueHandshake()
{
    ERR_clear_error();
    const int result = SSL_do_handshake(_ssl);
    if (result == 1) {
        return false;
    }
    const int error = SSL_get_error(_ssl, result);
    if (error == SSL_ERROR_WANT_WRITE) {
        return true;
    }
    if (error != SSL_ERROR_WANT_READ) {
        const long verifyResult = SSL_get_verify_result(_ssl);
        SWARN("SSL handshake error #" << error << " (" << _popErrorString() << ")"
              << (verifyResult == X509_V_OK ? "" : " certificate: " + string(X509_verify_cert_error_string(verifyResult))));
    }
    return false;
}

int SSSLState::send(const char* buffer, int length)
{
    // Send as much as possible and report what happened
    SASSERT(buffer);
    if (length <= 0) {
        return 0;
    }
    ERR_clear_error();
    const int numSent = SSL_write(_ssl, buffer, length);
    if (numSent > 0) {
        return numSent;
    }

    // Handle the result
    const int error = SSL_get_error(_ssl, numSent);
    switch (error) {
        case SSL_ERROR_WANT_READ:
        case SSL_ERROR_WANT_WRITE:
            return 0; // retry

        case SSL_ERROR_ZERO_RETURN:
        case SSL_ERROR_SYSCALL:
            // Connection closed by peer. This can occur when trying to send after server has
            // closed (e.g., after sending error response). Normal with proxies.
            SDEBUG("SSL connection closed during send");
            ERR_clear_error();
            return -1;

        default:
            SINFO("SSL reports send error #" << error << " (" << _popErrorString() << ")");
            return -1;
    }
}

int SSSLState::recv(char* buffer, int length)
{
    // Receive as much as we can and report what happened
    SASSERT(buffer);
    ERR_clear_error();
    const int numRecv = SSL_read(_ssl, buffer, length);
    if (numRecv > 0) {
        return numRecv;
    }

    // Handle the response
    const int error = SSL_get_error(_ssl, numRecv);
    switch (error) {
        case SSL_ERROR_WANT_READ:
        case SSL_ERROR_WANT_WRITE:
            // retry
            return 0;

        case SSL_ERROR_ZERO_RETURN:
            // the connection is about to be closed
            SINFO("SSL reports SSL_ERROR_ZERO_RETURN");
            return -1;

        case SSL_ERROR_SYSCALL:
            // Connection reset by peer
            SINFO("SSL connection reset (" << strerror(errno) << ")");
            ERR_clear_error();
            return -1;

        default:
            // A close without a TLS close_notify is normal when the server closes after sending its response, especially
            // through proxies that tear down the CONNECT tunnel when the target server closes. Don't log as error.
            if (error == SSL_ERROR_SSL && ERR_GET_REASON(ERR_peek_error()) == SSL_R_UNEXPECTED_EOF_WHILE_READING) {
                SDEBUG("SSL connection closed (EOF)");
                ERR_clear_error();
                return -1;
            }
            SINFO("SSL reports recv error #" << error << " (" << _popErrorString() << ")");
            return -1;
    }
}

int SSSLState::send(const SFastBuffer& buffer)
{
    // Unwind the buffer
    return send(buffer.c_str(), (int) buffer.size());
}

bool SSSLState::sendConsume(SFastBuffer& sendBuffer)
{
    // Send as much as we can and return whether the socket is still alive
    if (sendBuffer.empty()) {
        return true;
    }

    // Nothing to send, assume we're alive
    int numSent = send(sendBuffer);
    if (numSent > 0) {
        sendBuffer.consumeFront(numSent);
    }

    // Done!
    return numSent != -1;
}

bool SSSLState::recvAppend(SFastBuffer& recvBuffer)
{
    char buffer[1024 * 16];
    int numRecv = 0;
    while ((numRecv = recv(buffer, sizeof(buffer))) > 0) {
        // Got some more data
        recvBuffer.append(buffer, numRecv);
    }

    // Return whether or not the socket is still alive
    return numRecv != -1;
}
