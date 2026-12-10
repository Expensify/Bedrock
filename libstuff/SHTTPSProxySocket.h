#pragma once

#include "libstuff/SFastBuffer.h"
#include <libstuff/STCPManager.h>

class SHTTPSProxySocket : public STCPManager::Socket {
public:
    // Establishes a plaintext CONNECT tunnel before starting TLS to the target host.
    SHTTPSProxySocket(const string& proxyAddress, const string& host, const string& requestID);

    // `connection` cannot be null.
    SHTTPSProxySocket(const string& proxyAddress, shared_ptr<const STCPManager::MTLSConnection> connection, const string& requestID);
    SHTTPSProxySocket(SHTTPSProxySocket&& from);

    ~SHTTPSProxySocket();

    // Allow us to send and receive without SSL at the start.
    virtual bool send(size_t* bytesSentCount = nullptr) override;
    virtual bool send(const string& buffer, size_t* bytesSentCount = nullptr) override;
    virtual bool recv() override;

    // There's no SSL until the proxy accepts the CONNECT, and until then the request waits in the send buffer, so only
    // the CONNECT itself needs the socket to be writable.
    virtual bool wantsToSend() override;

    // True once the proxy has accepted the CONNECT and the tunnel to the target host is open. Until then, nothing has
    // been sent to the target host.
    bool tunnelEstablished() const;

private:

    // These should contain the address and port, i.e.:
    // www.proxy.com:443
    // or:
    // 127.0.0.1:443
    string proxyAddress;
    string hostname;
    string requestID;

    // Before we can send real HTTPS data, we need to establish the connecton to the proxy.
    bool proxyNegotiationComplete = false;
    bool filledPreSendBuffer = false;
    SFastBuffer preSendBuffer;
};
