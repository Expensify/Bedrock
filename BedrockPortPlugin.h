#pragma once
#include "libstuff/SData.h"
#include "libstuff/STCPManager.h"

class BedrockPortPlugin {
  public:
    virtual ~BedrockPortPlugin() = default;
    virtual const string& getName() const = 0;
    virtual string getPort() { return ""; }
    virtual uint64_t getPortReadTimeoutMs() const { return 0; }
    virtual void onPortAccept(STCPManager::Socket* socket) {}
    virtual void onPortRecv(STCPManager::Socket* socket, SData& request) {}
};
