#pragma once
#include <condition_variable>
#include <thread>

#include <libstuff/libstuff.h>
#include <BedrockPlugin.h>
#include <BedrockServer.h>

class TestHTTPSManager : public SHTTPSManager {
public:
    TestHTTPSManager(BedrockPlugin& plugin_) : SHTTPSManager(plugin_)
    {
    }

    unique_ptr<Transaction> send(const string& url, const SData& request);
    virtual bool _onRecv(Transaction& transaction) override;

    // Like _httpsSend in the base class, but doesn't actually send, so we can test timeouts.
    unique_ptr<Transaction> httpsDontSend(const string& url, const SData& request);

    virtual ~TestHTTPSManager();
};

class BedrockPlugin_TestPlugin : public BedrockPlugin
{
public:
    BedrockPlugin_TestPlugin(BedrockServer& s);
    ~BedrockPlugin_TestPlugin();
    void upgradeDatabase(SQLite& db);
    virtual const string& getName() const;

    static const string name;
    virtual bool preventAttach();
    static void onPrepareHandler(SQLite& db, int64_t tableID);
    void stateChanged(SQLite& db, SQLiteNodeState newState);

    virtual unique_ptr<BedrockCommand> getCommand(SQLiteCommand&& baseCommand);

    TestHTTPSManager* httpsManager;
    bool shouldPreventAttach = false;

    // This is a hack, but it lets one command store data for another command to read. This lets us inspect the output
    // of one command from another, even if the first command never sends a response.
    static mutex dataLock;
    static map<string, string> arbitraryData;

    // Tests setting of an ID value in stateChanged after an upgrade is completed.
    atomic<int64_t> _maxID;

    // Counts the after-commit callbacks this node has seen, so a test can check that they fire on a follower
    // applying a replicated commit, not just on the leader.
    inline static atomic<uint64_t> afterCommitCount{0};

    static void afterCommitCallback();

    atomic<uint64_t> stateChangeCount{0};
    atomic<uint64_t> synchronizeCount{0};

    enum class HandoffCommit { IDLE, PAUSED, RELEASED };
    HandoffCommit handoffCommit = HandoffCommit::IDLE;
    mutex handoffMutex;
    condition_variable handoffCV;
    static int pauseForStandDown(unsigned, void* context, void* statement, void*);

    // Stage three disjoint writes against the same read snapshot before allowing any of them to commit.
    void waitForBlankCommitGroup();

    mutex blankCommitMutex;
    condition_variable blankCommitCV;
    uint64_t blankCommitGeneration = 0;
    int blankCommitArrivals = 0;
    bool blankCommitBarrierFailed = false;

    // Deletes rows through writeLocalUnreplicated from a long-lived thread of its own. This will be used to
    // test that writeLocalUnreplicated can run while other threads are committing.
    unique_ptr<thread> unreplicatedDeleterThread;
    mutex unreplicatedDeleterMutex;
    condition_variable unreplicatedDeleterCV;
    list<int64_t> unreplicatedDeleteQueue;
    bool unreplicatedDeleterStop = false;

    void serverStopping();
};

class TestPluginCommand : public BedrockCommand {
public:
    TestPluginCommand(SQLiteCommand&& baseCommand, BedrockPlugin_TestPlugin* plugin);
    ~TestPluginCommand();
    virtual void prePeek(SQLite& db) override;
    virtual bool peek(SQLite& db) override;
    virtual void process(SQLite& db) override;
    virtual void postProcess(SQLite& db) override;
    virtual bool shouldPrePeek() override;
    virtual bool shouldPostProcess() override;
    virtual void reset(BedrockCommand::STAGE stage) override;

    bool shouldEnableOnPrepareNotification(const SQLite& db, void(**handler)(SQLite & _db, int64_t tableID)) override;

    virtual string serializeData() const override;
    virtual void deserializeData(const string& data) override;

private:
    void journalTest(SQLite& db);

    BedrockPlugin_TestPlugin& plugin()
    {
        return static_cast<BedrockPlugin_TestPlugin&>(*_plugin);
    }

    bool pendingResult;
    string chainedHTTPResponseContent;
    string urls;
    string serializedDataString;
};
