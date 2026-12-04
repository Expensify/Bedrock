#include <libstuff/AutoScopeOnPrepare.h>
#include <libstuff/libstuff.h>
#include "SQLiteCore.h"
#include "SQLite.h"
#include "SQLiteNode.h"
#include "libstuff/sqlite3.h"

SQLiteCore::SQLiteCore(SQLite& db) : _db(db)
{
}

SQLiteCore::COMMIT_RESULT SQLiteCore::commit(const SQLiteNode& node, uint64_t& commitID, string& transactionHash,
                                             const string& commandName, bool needsPluginNotification,
                                             void (*notificationHandler)(SQLite& _db, int64_t tableID),
                                             chrono::microseconds commitLockTimeout, atomic<bool>* abortPtr,
                                             bool* conflict) noexcept
{
    if (conflict) {
        *conflict = false;
    }
    // This handler only needs to exist in prepare so we scope it here to automatically unset
    // the handler function once we are done with prepare.
    {
        AutoScopeOnPrepare onPrepare(needsPluginNotification, _db, notificationHandler);

        // This will fail only if we can't acquire the commit lock respecting the command timeout, or the command is aborted while waiting for it.
        // `prepare` gives up on an abort before it reports a timeout, so an unset abort flag means the lock wait ran out.
        if (!_db.prepare(&commitID, &transactionHash, commitLockTimeout, abortPtr)) {
            _db.rollback(commandName);
            return abortPtr && abortPtr->load() ? COMMIT_RESULT::CONFLICT : COMMIT_RESULT::TIMEOUT;
        }
    }

    // Check for any state other than leading and refuse.
    if (node.getState() != SQLiteNodeState::LEADING) {
        SINFO("No longer leading, rolling back.");
        _db.rollback(commandName);
        return COMMIT_RESULT::CONFLICT;
    }

    // Perform the actual commit, rollback if it fails.
    int errorCode = _db.commit(commitID, SQLiteNode::stateName(node.getState()), commandName);
    if (errorCode) {
        if (errorCode == SQLITE_BUSY_SNAPSHOT) {
            if (conflict) {
                *conflict = true;
            }
            // No extra logging needed for expected case.
        } else if (errorCode == SQLite::COMMIT_DISABLED) {
            SINFO("Commits currently disabled, rolling back.");
        } else {
            SWARN("Unexpected commit error: " << errorCode << ", rolling back.");
        }
        _db.rollback(commandName);
        if (commitID) {
            // A failed HC-Tree leader commit can still allocate a CID and write
            // an empty journal entry, which the followers must receive.
            node.notifyCommit();
        }
        return COMMIT_RESULT::CONFLICT;
    }

    if (!commitID) {
        transactionHash.clear();
    }
    return COMMIT_RESULT::OK;
}

void SQLiteCore::rollback(const string& commandName)
{
    _db.rollback(commandName);
}
