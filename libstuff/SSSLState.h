#pragma once

#include <openssl/ssl.h>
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
    SSSLState(const SSSLState&) = delete;
    SSSLState& operator=(const SSSLState&) = delete;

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
    void _initialize(const string& hostname);
    void _initializeMTLS(const STCPManager::MTLSConnection& connection);

    // Returns the oldest error on this thread's OpenSSL error queue as text, and clears the queue.
    static string _popErrorString();

    // A PEM password callback that refuses, so an encrypted key fails instead of prompting on the terminal.
    static int _refusePassword(char* buffer, int size, int isWriting, void* userData);

    SSL* _ssl;
    int _socket;

    static SSL_CTX* _context;
};
