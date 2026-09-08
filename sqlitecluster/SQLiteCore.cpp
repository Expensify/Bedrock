#include <libstuff/AutoScopeOnPrepare.h>
#include <libstuff/libstuff.h>
#include "SQLiteCore.h"
#include "SQLite.h"
#include "SQLiteNode.h"

SQLiteCore::SQLiteCore(SQLite& db) : _db(db)
{ }

bool SQLiteCore::commit(const SQLiteNode& node, uint64_t& commitID, string& transactionHash, bool needsPluginNotification,
                        void (*notificationHandler)(SQLite& _db, int64_t tableID), bool* conflict) noexcept {

    // This handler only needs to exist in prepare so we scope it here to automatically unset
    // the handler function once we are done with prepare.
    {
        AutoScopeOnPrepare onPrepare(needsPluginNotification, _db, notificationHandler);
        // This should always succeed.
        SASSERT(_db.prepare(&commitID, &transactionHash));
    }

    // Check for any state other than leading and refuse.
    if (node.getState() != SQLiteNodeState::LEADING) {
        SINFO("No longer leading, rolling back.");
        _db.rollback();
        return false;
    }

    // If there's nothing to commit, we won't bother, but warn, as we should have noticed this already.
    if (_db.getUncommittedHash().empty()) {
        SWARN("Commit called with nothing to commit.");
        return true;
    }

    // Perform the actual commit, rollback if it fails.
    int errorCode = _db.commit(SQLiteNode::stateName(node.getState()));
    if (errorCode == SQLITE_BUSY_SNAPSHOT) {
        if (conflict) {
            *conflict = true;
        }
        _db.rollback();
        return false;
    } else if (errorCode == SQLite::COMMIT_DISABLED) {
        SINFO("Commits currently disabled, rolling back.");
        _db.rollback();
        return false;
    }

    return true;
}

void SQLiteCore::rollback() {
    _db.rollback();
}
