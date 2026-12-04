#pragma once
#include "libstuff/SData.h"
#include "libstuff/STCPManager.h"

// Shared only by command and metric plugins that own ports. Metric exporters
// do not process commands and should not need BedrockPlugin's server reference,
// database hooks, timers, or getCommand implementation.
class BedrockPortPlugin {
public:
    virtual ~BedrockPortPlugin() = default;
    virtual const string& getName() const = 0;

    virtual string getPort()
    {
        return "";
    }

    virtual uint64_t getPortRequestTimeoutMs() const
    {
        return 0;
    }

    virtual void onPortAccept(STCPManager::Socket* socket)
    {
    }

    virtual void onPortRecv(STCPManager::Socket* socket, SData& request)
    {
    }
};
