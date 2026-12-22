#pragma once

#include <future>
#include <libstuff/libstuff.h>
#include <libstuff/sqlite3.h>

struct CommitPause
{
    promise<void> atCommit;
    promise<void> resume;
    bool timedOut = false;

    static int trace(unsigned, void* context, void* statement, void*)
    {
        if (SIEquals(sqlite3_sql(static_cast<sqlite3_stmt*>(statement)), "COMMIT")) {
            // SQLite has assigned the CID, but the committing handle hasn't returned it to Bedrock yet.
            auto& pause = *static_cast<CommitPause*>(context);
            pause.atCommit.set_value();
            pause.timedOut = pause.resume.get_future().wait_for(5s) != future_status::ready;
        }
        return 0;
    }
};
