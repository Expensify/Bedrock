#include <BedrockPlugin.h>
#include <libstuff/SData.h>
#include <libstuff/JSON/Value.h>
#include <libstuff/SQResult.h>
#include <test/lib/BedrockTester.h>
#include <test/tests/jobs/JobTestHelper.h>

struct RetryJobTest : tpunit::TestFixture
{
    RetryJobTest()
        : tpunit::TestFixture("RetryJob",
                              BEFORE_CLASS(RetryJobTest::setupClass),
                              TEST(RetryJobTest::nonExistentJob),
                              TEST(RetryJobTest::notInRunningState),
                              TEST(RetryJobTest::parentIsNotPaused),
                              TEST(RetryJobTest::removeFinishedAndCancelledChildren),
                              TEST(RetryJobTest::updateData),
                              TEST(RetryJobTest::rerunIfDataChangedThreeWayMerge),
                              TEST(RetryJobTest::oversizedSnapshotRejectsCheckedRetry),
                              TEST(RetryJobTest::rerunJobGetsNewWorkerAttempt),
                              TEST(RetryJobTest::retireOneEntryFromOversizedJob),
                              TEST(RetryJobTest::checkedRetryWithoutRemovalsKeepsPendingData),
                              TEST(RetryJobTest::parkedJobWakesOnlyForChangedData),
                              TEST(RetryJobTest::archivesLargeCheckpointWithCheckedMove),
                              TEST(RetryJobTest::negativeDelay),
                              TEST(RetryJobTest::positiveDelay),
                              TEST(RetryJobTest::delayError),
                              TEST(RetryJobTest::hasRepeat),
                              TEST(RetryJobTest::hasRepeatStartOfHour),
                              TEST(RetryJobTest::hasRepeatStartOfHourNotLast),
                              TEST(RetryJobTest::hasRepeatScheduledMissedWindowReanchors),
                              TEST(RetryJobTest::hasRepeatScheduledLongIntervalNotReanchored),
                              TEST(RetryJobTest::hasRepeatScheduledSnappingModifierNotReanchored),
                              TEST(RetryJobTest::hasRetryAfterScheduledMissedWindowReanchors),
                              TEST(RetryJobTest::inRunqueuedState),
                              TEST(RetryJobTest::simplyRetryWithNextRun),
                              TEST(RetryJobTest::changeNameAndPriority),
                              TEST(RetryJobTest::changeName),
                              TEST(RetryJobTest::changePriority),
                              TEST(RetryJobTest::hasRepeatWithNextRun),
                              TEST(RetryJobTest::hasRepeatWithDelay),
                              TEST(RetryJobTest::hasRepeatWithNextRunIgnoreRepeat),
                              TEST(RetryJobTest::hasDelayAndNextRun),
                              TEST(RetryJobTest::simpleRetryWithHttp),
                              AFTER(RetryJobTest::tearDown),
                              AFTER_CLASS(RetryJobTest::tearDownClass))
    {
    }

    BedrockTester* tester;

    void setupClass()
    {
        tester = new BedrockTester({{"-plugins", "Jobs,DB"}}, {});
    }

    // Reset the jobs table
    void tearDown()
    {
        SData command("Query");
        command["query"] = "DELETE FROM jobs WHERE jobID > 0;";
        tester->executeWaitVerifyContent(command);
    }

    void tearDownClass()
    {
        delete tester;
    }

    // Throw an error if the job doesn't exist
    void nonExistentJob()
    {
        SData command("RetryJob");
        command["jobID"] = "1";
        tester->executeWaitVerifyContent(command, "404 No job with this jobID");
    }

    // Throw an error if the job is not in RUNNING state
    void notInRunningState()
    {
        // Create a job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command, "405 Can only retry/finish RUNNING and RUNQUEUED jobs");
    }

    // If job has a parentID, the parent should be paused
    void parentIsNotPaused()
    {
        // Create the parent
        SData command("CreateJob");
        command["name"] = "parent";
        STable response = tester->executeWaitVerifyContentTable(command);
        string parentID = response["jobID"];

        // Get the parent
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "parent";
        tester->executeWaitVerifyContent(command);

        // Create the child
        command.clear();
        command.methodLine = "CreateJob";
        command["name"] = "child";
        command["parentJobID"] = parentID;
        response = tester->executeWaitVerifyContentTable(command);
        string childID = response["jobID"];

        // It's not possible to put the child in the QUEUED state without the parent being paused
        // and a child cannot being the RUNNING state without first being the QUEUED state
        // but we check for this to make sure something funky didn't occur.
        // We'll manually put the child in the RUNNING state to hit this condition
        command.clear();
        command.methodLine = "Query";
        command["query"] = "UPDATE jobs SET state = 'RUNNING' WHERE jobID = " + childID + ";";
        tester->executeWaitVerifyContent(command);

        // Retry the child
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = childID;
        tester->executeWaitVerifyContent(command, "405 Can only retry/finish child job when parent is PAUSED");
    }

    // Child jobs that are in the FINISHED or CANCELLED state should be deleted when the parent is finished
    void removeFinishedAndCancelledChildren()
    {
        // Create the parent
        SData command("CreateJob");
        command["name"] = "parent";
        STable response = tester->executeWaitVerifyContentTable(command);
        string parentID = response["jobID"];

        // Get the parent
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "parent";
        tester->executeWaitVerifyContent(command);

        // Create the children
        command.clear();
        command.methodLine = "CreateJob";
        command["name"] = "child_finished";
        command["parentJobID"] = parentID;
        response = tester->executeWaitVerifyContentTable(command);
        string finishedChildID = response["jobID"];
        command.clear();
        command.methodLine = "CreateJob";
        command["name"] = "child_cancelled";
        command["parentJobID"] = parentID;
        response = tester->executeWaitVerifyContentTable(command);
        string cancelledChildID = response["jobID"];
        command.clear();

        // Finish the parent
        command.clear();
        command.methodLine = "FinishJob";
        command["jobID"] = parentID;
        tester->executeWaitVerifyContent(command);

        // Get a child job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "child_finished";
        tester->executeWaitVerifyContent(command);

        // The parent may have other children from mock requests, delete them.
        command.clear();
        command.methodLine = "Query";
        command["Query"] = "DELETE FROM jobs WHERE parentJobID = " + parentID + " AND JSON_EXTRACT(data, '$.mockRequest') IS NOT NULL;";
        tester->executeWaitVerifyContent(command);

        // Cancel a child
        // if this goes 2nd this doesn't retry the parent job
        command.clear();
        command.methodLine = "CancelJob";
        command["jobID"] = cancelledChildID;
        tester->executeWaitVerifyContent(command);

        // Finish a child
        command.clear();
        command.methodLine = "FinishJob";
        command["jobID"] = finishedChildID;
        tester->executeWaitVerifyContent(command);

        // Retry the parent
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "parent";
        tester->executeWaitVerifyContent(command);
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = parentID;
        tester->executeWaitVerifyContent(command);

        // Confirm that the FINISHED and CANCELLED children are deleted
        SQResult result;
        tester->readDB("SELECT count(*) FROM jobs WHERE jobID != " + parentID + " AND JSON_EXTRACT(data, '$.mockRequest') IS NULL;", result);
        ASSERT_EQUAL(SToInt(result[0][0]), 0);
    }

    // Update the job data if new data is passed
    void updateData()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        STable data;
        data["foo"] = "bar";
        data["bar"] = "foo";
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["data"] = SComposeJSONObject(data);
        tester->executeWaitVerifyContent(command);

        // Confirm the data updated
        SQResult result;
        tester->readDB("SELECT data FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], SComposeJSONObject(data));
    }

    void rerunIfDataChangedThreeWayMerge()
    {
        // Given a worker running an opted-in unique job
        const string initialData =
            "{\"conflict\":10.5,\"emptyObject\":{},"
            "\"uint64\":18446744073709551615,\"workerChange\":\"old\",\"workerDelete\":true,"
            "\"workerNull\":1,\"enqueueDelete\":true,\"enqueueChange\":\"old\","
            "\"nested\":{\"a\":1,\"b\":2}}";
        SData command("CreateJob");
        command["name"] = "retry-merge";
        command["data"] = initialData;
        command["repeat"] = "FINISHED, +1 DAY";
        command["unique"] = "true";
        command["rerunIfDataChanged"] = "true";
        const string jobID = tester->executeWaitVerifyContentTable(command)["jobID"];

        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "retry-merge";
        const STable runningJob = tester->executeWaitVerifyContentTable(command);
        const string expectedData = runningJob.at("data");
        ASSERT_TRUE(JSON::Value::parse(initialData) == JSON::Value::parse(expectedData));

        // And a duplicate enqueue changes the stored data and priority
        command.clear();
        command.methodLine = "CreateJob";
        command["name"] = "retry-merge";
        command["data"] = "{\"conflict\":11.5,\"enqueueDelete\":null,"
            "\"enqueueChange\":\"new\",\"enqueueAdd\":true}";
        command["repeat"] = "FINISHED, +1 DAY";
        command["jobPriority"] = "750";
        command["unique"] = "true";
        command["rerunIfDataChanged"] = "true";
        tester->executeWaitVerifyContent(command);

        // When the worker retries with edits to its original data
        const string workerData =
            "{\"conflict\":10.5,\"emptyObject\":{},"
            "\"uint64\":18446744073709551615,\"workerChange\":\"new\",\"workerNull\":null,"
            "\"enqueueDelete\":true,\"enqueueChange\":\"old\",\"workerAdd\":true,"
            "\"nested\":{\"a\":1,\"b\":2}}";

        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["expectedData"] = expectedData;
        command["data"] = workerData;
        command["nextRun"] = "2042-04-02 00:42:42";
        command["ignoreRepeat"] = "true";
        command["name"] = "stale-name";
        command["jobPriority"] = "1000";
        tester->executeWaitVerifyContent(command);

        // Then Bedrock honors the retry time and preserves the current name and priority
        SQResult result;
        tester->readDB("SELECT state, name, nextRun, priority, data FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], "QUEUED");
        ASSERT_EQUAL(result[0][1], "retry-merge");
        ASSERT_EQUAL(result[0][2], "2042-04-02 00:42:42");
        ASSERT_EQUAL(result[0][3], "750");

        // And enqueue changes take precedence over worker changes to the same fields
        const string expectedMergedData =
            "{\"_bedrockRerunIfDataChanged\":true,\"conflict\":11.5,"
            "\"emptyObject\":{},\"uint64\":18446744073709551615,\"workerChange\":\"new\","
            "\"workerNull\":null,\"enqueueChange\":\"new\",\"enqueueAdd\":true,\"workerAdd\":true,"
            "\"nested\":{\"a\":1,\"b\":2}}";
        auto mergedData = JSON::Value::parse(result[0][4]);
        ASSERT_EQUAL(mergedData["_bedrockJobAttempt"].getString(), runningJob.at("jobAttempt"));
        mergedData.erase("_bedrockJobAttempt");
        ASSERT_TRUE(mergedData == JSON::Value::parse(expectedMergedData));
    }

    void oversizedSnapshotRejectsCheckedRetry()
    {
        const string jobName = "oversized-legacy-queue";
        JSON::Value agents = JSON::Value::object({});
        const string comment(14900, 'a');
        for (int index = 0; index < 80; ++index) {
            agents[to_string(index)] = JSON::Value({{"revision", index}, {"comment", comment}});
        }
        const JSON::Value data({{"agents", move(agents)}, {"reportActivityWakeVersion", 7}});
        ASSERT_TRUE(data.serialize().size() > BedrockPlugin::MAX_SIZE_BLOB);

        SData create("CreateJobs");
        create["jobs"] = JSON::Value::singleItemArray(JSON::Value({
            {"name", jobName},
            {"data", data},
            {"unique", true},
            {"rerunIfDataChanged", true},
        })).serialize();
        const auto created = JSON::Value::parse(tester->executeWaitVerifyContent(create));
        ASSERT_EQUAL(created["jobIDs"].size(), 1);

        SData getJob("GetJob");
        getJob["name"] = jobName;
        const auto claimed = JSON::Value::parse(tester->executeWaitVerifyContent(getJob));
        const string expectedData = claimed["expectedData"].getString();
        ASSERT_TRUE(expectedData.size() > BedrockPlugin::MAX_SIZE_BLOB);
        ASSERT_TRUE(JSON::Value::parse(expectedData) == data);

        SData retry("RetryJob");
        retry["jobID"] = to_string(claimed["jobID"].getInt());
        retry["expectedData"] = expectedData;
        retry["data"] = R"({"agents":{},"reportActivityWakeVersion":7})";
        tester->executeWaitVerifyContent(retry, "402 Malformed expectedData");

        SData queryJob("QueryJob");
        queryJob["jobID"] = retry["jobID"];
        const auto saved = tester->executeWaitVerifyContentTable(queryJob);
        ASSERT_EQUAL(saved.at("state"), "RUNNING");
        const auto savedData = JSON::Value::parse(saved.at("data"));
        ASSERT_TRUE(savedData["agents"] == data["agents"]);
        ASSERT_EQUAL(savedData["reportActivityWakeVersion"].getInt(), 7);
    }

    void rerunJobGetsNewWorkerAttempt()
    {
        const string jobName = "checked-queue-attempt";
        SData create("CreateJob");
        create["name"] = jobName;
        create["unique"] = "true";
        create["rerunIfDataChanged"] = "true";
        const string jobID = tester->executeWaitVerifyContentTable(create).at("jobID");

        SData getJob("GetJob");
        getJob["name"] = jobName;
        const auto firstJob = JSON::Value::parse(tester->executeWaitVerifyContent(getJob));
        const string firstAttempt = firstJob.getStringMemberWithDefault("jobAttempt");
        ASSERT_FALSE(firstAttempt.empty());
        ASSERT_FALSE(firstJob["data"].hasMember("_bedrockJobAttempt"));

        SData update("UpdateJob");
        update["jobID"] = jobID;
        update["data"] = R"({"_BEDROCKJOBATTEMPT":"client-attempt","changed":true})";
        tester->executeWaitVerifyContent(update);
        const auto stored = JSON::Value::parse(tester->readDB("SELECT data FROM jobs WHERE jobID = " + SQ(jobID) + ";"));
        ASSERT_EQUAL(stored["_bedrockJobAttempt"].getString(), firstAttempt);
        ASSERT_FALSE(stored.hasMember("_BEDROCKJOBATTEMPT"));
        ASSERT_TRUE(stored["changed"].getBool());

        SData retry("RetryJob");
        retry["jobID"] = jobID;
        retry["delay"] = "0";
        tester->executeWaitVerifyContent(retry);

        const auto nextJob = JSON::Value::parse(tester->executeWaitVerifyContent(getJob));
        ASSERT_EQUAL(nextJob["jobID"].getInt(), firstJob["jobID"].getInt());
        const string nextAttempt = nextJob.getStringMemberWithDefault("jobAttempt");
        ASSERT_FALSE(nextAttempt.empty());
        ASSERT_NOT_EQUAL(firstAttempt, nextAttempt);

        // Older stored roots can still have finished children that the standard retry cleans up.
        SData seedChild("Query");
        seedChild["Query"] = "INSERT INTO jobs(created,jobID,state,name,nextRun,repeat,data,parentJobID) "
            "SELECT created,-1,'FINISHED','finished-child',nextRun,'','{}',jobID FROM jobs WHERE jobID = " + SQ(jobID) + ";";
        tester->executeWaitVerifyContent(seedChild);
        retry.methodLine = "RetryJobWithDataPatch";
        retry["jobAttempt"] = nextAttempt;
        retry.content = "[]";
        tester->executeWaitVerifyContent(retry, "409 Job attempt changed");
        ASSERT_EQUAL(tester->readDB("SELECT state FROM jobs WHERE jobID = " + SQ(jobID) + ";"), "RUNNING");
    }

    void retireOneEntryFromOversizedJob()
    {
        const string jobName = "oversized-entry-retirement";
        const JSON::Value completedEvent({{"revision", "A"}, {"comment", string(14900, 'a')}});
        const JSON::Value completedProgress({{"revision", "A"}, {"status", "complete"}});
        JSON::Value agents = JSON::Value::object({{"completed", completedEvent}});
        for (int index = 0; index < 80; ++index) {
            agents["pending-" + to_string(index)] = completedEvent;
        }
        const JSON::Value data({
            {"agents", move(agents)},
            {"agentProgress", JSON::Value::object({{"receipt-A", completedProgress}})},
            {"reportActivityWakeVersion", 7},
        });

        SData create("CreateJobs");
        create["jobs"] = JSON::Value::singleItemArray(JSON::Value({
            {"name", jobName}, {"data", data}, {"unique", true}, {"rerunIfDataChanged", true},
        })).serialize();
        tester->executeWaitVerifyContent(create);

        SData getJobs("GetJobs");
        getJobs["name"] = jobName;
        getJobs["numResults"] = "1";
        getJobs["jobEntryDigestObjects"] = "agents,agentProgress";
        const auto response = JSON::Value::parse(tester->executeWaitVerifyContent(getJobs));
        ASSERT_EQUAL(response["jobs"].size(), 1);
        const auto& runningJob = response["jobs"][0];
        ASSERT_TRUE(runningJob["expectedData"].getString().size() > BedrockPlugin::MAX_SIZE_BLOB);
        ASSERT_TRUE(runningJob.hasMember("jobEntryDigests"));
        const auto& digests = runningJob["jobEntryDigests"];
        ASSERT_EQUAL(digests["agents"]["completed"].getString(), SToHex(SHashSHA256(completedEvent.serialize())));
        ASSERT_EQUAL(digests["agentProgress"]["receipt-A"].getString(), SToHex(SHashSHA256(completedProgress.serialize())));
        ASSERT_FALSE(digests.hasMember("reportActivityWakeVersion"));
        ASSERT_FALSE(digests.hasMember("_bedrockJobAttempt"));

        SData enqueue("CreateJob");
        enqueue["name"] = jobName;
        enqueue["unique"] = "true";
        enqueue["data"] = R"({"agents":{"later":{"revision":"B"}},"reportActivityWakeVersion":8})";
        tester->executeWaitVerifyContent(enqueue);

        SData retire("RetryJobWithDataPatch");
        retire["jobID"] = to_string(runningJob["jobID"].getInt());
        retire["jobAttempt"] = runningJob["jobAttempt"].getString();
        const vector<JSON::Value> removals = {
            JSON::Value({{"object", "agents"}, {"key", "completed"},
                        {"expectedSHA256", digests["agents"]["completed"]}}),
            JSON::Value({{"object", "agentProgress"}, {"key", "receipt-A"},
                        {"expectedSHA256", digests["agentProgress"]["receipt-A"]}}),
        };
        retire.content = JSON::Value(removals).serialize();
        retire["jobAttempt"] = "superseded-attempt";
        tester->executeWaitVerifyContent(retire, "409 Job attempt changed");

        retire["jobAttempt"] = runningJob["jobAttempt"].getString();
        auto changedProgress = removals;
        changedProgress[1]["expectedSHA256"] = string(64, '0');
        retire.content = JSON::Value(changedProgress).serialize();
        ASSERT_FALSE(JSON::Value::parse(tester->executeWaitVerifyContent(retire))["patchApplied"].getBool());

        const auto afterProgressConflict = JSON::Value::parse(tester->executeWaitVerifyContent(getJobs));
        retire["jobAttempt"] = afterProgressConflict["jobs"][0]["jobAttempt"].getString();
        retire.content = JSON::Value(removals).serialize();
        tester->executeWaitVerifyContent(retire);

        SData queryJob("QueryJob");
        queryJob["jobID"] = retire["jobID"];
        const auto saved = tester->executeWaitVerifyContentTable(queryJob);
        ASSERT_EQUAL(saved.at("state"), "QUEUED");
        const string savedDataText = saved.at("data");
        ASSERT_TRUE(savedDataText.size() > BedrockPlugin::MAX_SIZE_BLOB);
        const auto savedData = JSON::Value::parse(savedDataText);
        ASSERT_FALSE(savedData["agents"].hasMember("completed"));
        ASSERT_FALSE(savedData["agentProgress"].hasMember("receipt-A"));
        ASSERT_TRUE(savedData["agents"]["pending-0"] == completedEvent);
        ASSERT_EQUAL(savedData["agents"]["later"]["revision"].getString(), "B");
        ASSERT_EQUAL(savedData["reportActivityWakeVersion"].getInt(), 8);

        const auto requeued = JSON::Value::parse(tester->executeWaitVerifyContent(getJobs));
        const auto& nextAttempt = requeued["jobs"][0];
        enqueue["data"] = R"({"agents":{"pending-0":{"revision":"C"}},"reportActivityWakeVersion":9})";
        tester->executeWaitVerifyContent(enqueue);

        retire["jobAttempt"] = nextAttempt["jobAttempt"].getString();
        const auto oldEntry = JSON::Value::object({
            {"object", "agents"},
            {"key", "pending-0"},
            {"expectedSHA256", nextAttempt["jobEntryDigests"]["agents"]["pending-0"]},
        });
        retire.content = JSON::Value::singleItemArray(JSON::Value(oldEntry)).serialize();
        ASSERT_FALSE(JSON::Value::parse(tester->executeWaitVerifyContent(retire))["patchApplied"].getBool());

        const auto afterConflict = tester->executeWaitVerifyContentTable(queryJob);
        ASSERT_EQUAL(afterConflict.at("state"), "QUEUED");
        const auto afterConflictData = JSON::Value::parse(afterConflict.at("data"));
        ASSERT_EQUAL(afterConflictData["agents"]["pending-0"]["revision"].getString(), "C");
        ASSERT_EQUAL(afterConflictData["reportActivityWakeVersion"].getInt(), 9);

        const auto afterEntryConflict = JSON::Value::parse(tester->executeWaitVerifyContent(getJobs));
        retire["jobAttempt"] = afterEntryConflict["jobs"][0]["jobAttempt"].getString();

        // The current attempt can save the earlier event's completion without overwriting the new event.
        const JSON::Value checkpoint({{"status", "complete"}, {"revision", "A"}});
        JSON::Value change({{"object", "agentProgress"}, {"key", "receipt-A"},
                           {"expectedSHA256", JSON::Value()}, {"value", checkpoint}});
        retire.content = JSON::Value::singleItemArray(JSON::Value(change)).serialize();
        tester->executeWaitVerifyContent(retire);
        const auto completedData = JSON::Value::parse(tester->executeWaitVerifyContentTable(queryJob).at("data"));
        ASSERT_TRUE(completedData["agentProgress"]["receipt-A"] == checkpoint);
        ASSERT_EQUAL(completedData["agents"]["pending-0"]["revision"].getString(), "C");
        ASSERT_EQUAL(completedData["reportActivityWakeVersion"].getInt(), 9);

        const auto completing = JSON::Value::parse(tester->executeWaitVerifyContent(getJobs));
        retire["jobAttempt"] = completing["jobs"][0]["jobAttempt"].getString();
        change["value"] = JSON::Value({{"status", "retry"}});
        retire.content = JSON::Value::singleItemArray(JSON::Value(change)).serialize();
        ASSERT_FALSE(JSON::Value::parse(tester->executeWaitVerifyContent(retire))["patchApplied"].getBool());

        const auto afterAbsenceConflict = JSON::Value::parse(tester->executeWaitVerifyContent(getJobs));
        retire["jobAttempt"] = afterAbsenceConflict["jobs"][0]["jobAttempt"].getString();

        // Keep the checkpoint if another enqueue reused the event's key.
        enqueue["data"] = R"({"agents":{"completed":{"revision":"A"}},"reportActivityWakeVersion":10})";
        tester->executeWaitVerifyContent(enqueue);
        const vector<JSON::Value> orphanRetirement = {
            JSON::Value({{"object", "agentProgress"}, {"key", "receipt-A"},
                        {"expectedSHA256", SToHex(SHashSHA256(checkpoint.serialize()))}}),
            JSON::Value({{"object", "agents"}, {"key", "completed"}, {"expectedSHA256", JSON::Value()}}),
        };
        retire.content = JSON::Value(orphanRetirement).serialize();
        ASSERT_FALSE(JSON::Value::parse(tester->executeWaitVerifyContent(retire))["patchApplied"].getBool());
        const auto afterRearrival = JSON::Value::parse(tester->executeWaitVerifyContentTable(queryJob).at("data"));
        ASSERT_TRUE(afterRearrival["agentProgress"]["receipt-A"] == checkpoint);
        ASSERT_EQUAL(afterRearrival["agents"]["completed"]["revision"].getString(), "A");
        ASSERT_EQUAL(afterRearrival["reportActivityWakeVersion"].getInt(), 10);

        const auto afterRequeue = JSON::Value::parse(tester->executeWaitVerifyContent(getJobs));
        retire["jobAttempt"] = afterRequeue["jobs"][0]["jobAttempt"].getString();
        retire.content = R"([{"object":"heldProgress","key":"first","expectedSHA256":null,"value":{"revision":"A"}},{"object":"heldProgress","key":"second","expectedSHA256":null,"value":{"revision":"B"}}])";
        ASSERT_TRUE(JSON::Value::parse(tester->executeWaitVerifyContent(retire))["patchApplied"].getBool());
        const auto savedHolds = JSON::Value::parse(tester->executeWaitVerifyContentTable(queryJob).at("data"))["heldProgress"];
        ASSERT_EQUAL(savedHolds["first"]["revision"].getString(), "A");
        ASSERT_EQUAL(savedHolds["second"]["revision"].getString(), "B");
    }

    void parkedJobWakesOnlyForChangedData()
    {
        const string name = "checked-parked-job";
        const string heldData = R"({"agentProgress":{"held-A":{"status":"held"}},"reportActivityWakeVersion":7})";
        SData enqueue("CreateJob");
        enqueue["name"] = name;
        enqueue["unique"] = "true";
        enqueue["rerunIfDataChanged"] = "true";
        enqueue["retryAfter"] = "+45 MINUTES";
        enqueue["data"] = heldData;
        const string jobID = tester->executeWaitVerifyContentTable(enqueue).at("jobID");

        SData dequeue("GetJob");
        dequeue["name"] = name;
        dequeue["jobEntryDigestObjects"] = "agentProgress";
        const auto first = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        ASSERT_TRUE(first.hasMember("jobDataDigest"));

        SData park("RetryJobWithDataPatch");
        park["jobID"] = jobID;
        park["jobAttempt"] = first["jobAttempt"].getString();
        park["parkIfUnchanged"] = first["jobDataDigest"].getString();
        park.content = "[]";

        // An arrival after dequeue must stop the active worker from parking it.
        enqueue["data"] = R"({"reportActivityWakeVersion":8})";
        tester->executeWaitVerifyContent(enqueue);
        const auto conflict = JSON::Value::parse(tester->executeWaitVerifyContent(park));
        ASSERT_FALSE(conflict["patchApplied"].getBool());
        SData query("QueryJob");
        query["jobID"] = jobID;
        const auto queued = tester->executeWaitVerifyContentTable(query);
        ASSERT_EQUAL(queued.at("state"), "QUEUED");
        const auto queuedData = JSON::Value::parse(queued.at("data"));
        ASSERT_EQUAL(queuedData["reportActivityWakeVersion"].getInt(), 8);
        ASSERT_FALSE(queuedData.hasMember("retryAfterCount"));
        ASSERT_EQUAL(queuedData["agentProgress"]["held-A"]["status"].getString(), "held");

        const auto second = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        tester->executeWaitVerifyContent(park, "409 Job attempt changed");
        park["jobAttempt"] = second["jobAttempt"].getString();
        park["parkIfUnchanged"] = second["jobDataDigest"].getString();
        ASSERT_TRUE(JSON::Value::parse(tester->executeWaitVerifyContent(park))["patchApplied"].getBool());
        ASSERT_EQUAL(tester->executeWaitVerifyContentTable(query).at("state"), "PAUSED");

        tester->executeWaitVerifyContent(enqueue);
        ASSERT_EQUAL(tester->executeWaitVerifyContentTable(query).at("state"), "PAUSED");

        SData enqueueBatch("CreateJobs");
        enqueueBatch["jobs"] = JSON::Value::singleItemArray(JSON::Value({
            {"name", name}, {"unique", true}, {"rerunIfDataChanged", true},
            {"data", JSON::Value::parse(R"({"reportActivityWakeVersion":9,"agents":{"later":{"revision":"B"}}})")},
        })).serialize();
        tester->executeWaitVerifyContent(enqueueBatch);
        ASSERT_EQUAL(tester->executeWaitVerifyContentTable(query).at("state"), "QUEUED");
        const auto third = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        const auto finalData = JSON::Value::parse(third["expectedData"].getString());
        ASSERT_EQUAL(finalData["agents"]["later"]["revision"].getString(), "B");
        ASSERT_EQUAL(finalData["agentProgress"]["held-A"]["status"].getString(), "held");
        tester->executeWaitVerifyContent(park, "409 Job attempt changed");

        // Passing the current identifier cannot revive a job whose running window expired.
        SData expire("Query");
        expire["Query"] = "UPDATE jobs SET nextRun = DATETIME('now', '-1 second') WHERE jobID = " + SQ(jobID) + ";";
        tester->executeWaitVerifyContent(expire);
        park["jobAttempt"] = third["jobAttempt"].getString();
        park["parkIfUnchanged"] = third["jobDataDigest"].getString();
        tester->executeWaitVerifyContent(park, "409 Job attempt changed");
        ASSERT_EQUAL(tester->executeWaitVerifyContentTable(query).at("state"), "RUNQUEUED");

        // A root waiting for a child stays on the ordinary child-job path when new data arrives.
        SData seedChild("Query");
        const string pauseJob = "UPDATE jobs SET state = 'PAUSED' WHERE jobID = " + SQ(jobID) + ";";
        seedChild["Query"] = pauseJob;
        tester->executeWaitVerifyContent(seedChild);
        enqueue["data"] = R"({"reportActivityWakeVersion":9})";
        enqueue["repeat"] = "HOURLY";
        tester->executeWaitVerifyContent(enqueue);
        ASSERT_EQUAL(tester->executeWaitVerifyContentTable(query).at("state"), "QUEUED");

        seedChild["Query"] = pauseJob;
        tester->executeWaitVerifyContent(seedChild);
        enqueue.erase("repeat");
        seedChild["Query"] = "INSERT INTO jobs(created,jobID,state,name,nextRun,repeat,data,parentJobID) "
            "SELECT created,NULL,'RUNNING','ordinary-child',nextRun,'','{}',jobID FROM jobs WHERE jobID = " + SQ(jobID) + ";";
        tester->executeWaitVerifyContent(seedChild);
        enqueue["data"] = R"({"reportActivityWakeVersion":10})";
        tester->executeWaitVerifyContent(enqueue);
        const auto rootWithChild = tester->executeWaitVerifyContentTable(query);
        ASSERT_EQUAL(rootWithChild.at("state"), "PAUSED");
        ASSERT_EQUAL(JSON::Value::parse(rootWithChild.at("data"))["reportActivityWakeVersion"].getInt(), 10);
    }

    void archivesLargeCheckpointWithCheckedMove()
    {
        const string name = "checked-large-checkpoint-archive";
        const JSON::Value checkpoint({{"revision", "A"}, {"data", string(1060000, 'x')}});
        SData create("CreateJobs");
        create["jobs"] = JSON::Value::singleItemArray(JSON::Value({
            {"name", name}, {"unique", true}, {"rerunIfDataChanged", true},
            {"data", JSON::Value({{"agentProgress", JSON::Value::object({{"runnable-A", checkpoint}, {"occupied", 1}})},
                                 {"agents", JSON::Value::object({{"same-key", JSON::Value({{"revision", "A"}})}})}})},
        })).serialize();
        tester->executeWaitVerifyContent(create);

        SData dequeue("GetJob");
        dequeue["name"] = name;
        dequeue["jobEntryDigestObjects"] = "agents,agentProgress";
        const auto first = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        const string archiveDigest = first["jobEntryDigests"]["agentProgress"]["runnable-A"].getString();
        ASSERT_EQUAL(archiveDigest, SToHex(SHashSHA256(checkpoint.serialize())));
        ASSERT_TRUE(first["expectedData"].getString().size() > BedrockPlugin::MAX_SIZE_BLOB);

        SData retry("RetryJobWithDataPatch");
        retry["jobID"] = to_string(first["jobID"].getInt());
        retry["jobAttempt"] = first["jobAttempt"].getString();
        JSON::Value from({{"object", "agentProgress"}, {"key", "runnable-A"}, {"expectedSHA256", string(64, '0')}});
        JSON::Value archive({{"object", "agentProgress"}, {"key", "archive-A"},
                            {"expectedSHA256", JSON::Value()}, {"moveFrom", from}});
        const JSON::Value hold({{"object", "agentProgress"}, {"key", "held-A"}, {"expectedSHA256", JSON::Value()},
                               {"value", JSON::Value({{"status", "held"}})}});
        retry.content = JSON::Value(vector<JSON::Value>{hold, archive}).serialize();
        ASSERT_FALSE(JSON::Value::parse(tester->executeWaitVerifyContent(retry))["patchApplied"].getBool());

        const auto next = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        const auto current = JSON::Value::parse(next["expectedData"].getString());
        ASSERT_TRUE(current["agentProgress"]["runnable-A"] == checkpoint);
        ASSERT_FALSE(current["agentProgress"].hasMember("held-A"));
        ASSERT_FALSE(current["agentProgress"].hasMember("archive-A"));

        archive["moveFrom"]["expectedSHA256"] = archiveDigest;
        retry.content = JSON::Value(vector<JSON::Value>{hold, archive}).serialize();
        ASSERT_TRUE(retry.content.size() < 1024);
        retry["jobAttempt"] = first["jobAttempt"].getString();
        tester->executeWaitVerifyContent(retry, "409 Job attempt changed");
        retry["jobAttempt"] = next["jobAttempt"].getString();
        auto duplicateMove = archive;
        duplicateMove["key"] = "duplicate-archive";
        retry.content = JSON::Value(vector<JSON::Value>{archive, duplicateMove}).serialize();
        tester->executeWaitVerifyContent(retry, "402 Invalid job data move");

        SData enqueue("CreateJob");
        enqueue["name"] = name;
        enqueue["unique"] = "true";
        enqueue["data"] = R"({"agents":{"same-key":{"revision":"B"}}})";
        tester->executeWaitVerifyContent(enqueue);
        const JSON::Value moveChangedAgent({{"object", "agentProgress"}, {"key", "archive-event"}, {"expectedSHA256", JSON::Value()},
                                           {"moveFrom", JSON::Value({{"object", "agents"}, {"key", "same-key"},
                                                                    {"expectedSHA256", first["jobEntryDigests"]["agents"]["same-key"]}})}});
        retry.content = JSON::Value(vector<JSON::Value>{hold, archive, moveChangedAgent}).serialize();
        ASSERT_FALSE(JSON::Value::parse(tester->executeWaitVerifyContent(retry))["patchApplied"].getBool());
        const auto afterArrival = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        retry["jobAttempt"] = afterArrival["jobAttempt"].getString();
        auto occupiedArchive = archive;
        occupiedArchive["key"] = "occupied";
        retry.content = JSON::Value(vector<JSON::Value>{hold, occupiedArchive}).serialize();
        ASSERT_FALSE(JSON::Value::parse(tester->executeWaitVerifyContent(retry))["patchApplied"].getBool());
        const auto afterCollision = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        const auto unchanged = JSON::Value::parse(afterCollision["expectedData"].getString());
        ASSERT_TRUE(unchanged["agentProgress"]["runnable-A"] == checkpoint);
        ASSERT_FALSE(unchanged["agentProgress"].hasMember("held-A"));
        ASSERT_FALSE(unchanged["agentProgress"].hasMember("archive-A"));
        ASSERT_EQUAL(unchanged["agentProgress"]["occupied"].getInt(), 1);
        retry["jobAttempt"] = afterCollision["jobAttempt"].getString();
        retry.content = JSON::Value(vector<JSON::Value>{hold, archive}).serialize();
        ASSERT_TRUE(JSON::Value::parse(tester->executeWaitVerifyContent(retry))["patchApplied"].getBool());
        const auto dequeued = JSON::Value::parse(tester->executeWaitVerifyContent(dequeue));
        const auto saved = JSON::Value::parse(dequeued["expectedData"].getString());
        ASSERT_FALSE(saved["agentProgress"].hasMember("runnable-A"));
        ASSERT_EQUAL(saved["agentProgress"]["held-A"]["status"].getString(), "held");
        ASSERT_TRUE(saved["agentProgress"]["archive-A"] == checkpoint);
        ASSERT_EQUAL(saved["agents"]["same-key"]["revision"].getString(), "B");
    }

    void checkedRetryWithoutRemovalsKeepsPendingData()
    {
        const string jobName = "checked-retry-with-pending-data";
        const string data = R"({"agents":{"pending":{"revision":"A"}},"agentProgress":{"saved":{"status":"retry"}},"reportActivityWakeVersion":8})";
        SData create("CreateJob");
        create["name"] = jobName;
        create["data"] = data;
        create["unique"] = "true";
        create["rerunIfDataChanged"] = "true";
        const string jobID = tester->executeWaitVerifyContentTable(create).at("jobID");

        SData getJob("GetJob");
        getJob["name"] = jobName;
        const auto claimed = JSON::Value::parse(tester->executeWaitVerifyContent(getJob));

        SData retry("RetryJobWithDataPatch");
        retry["jobID"] = jobID;
        retry["jobAttempt"] = claimed["jobAttempt"].getString();
        retry["delay"] = "30";
        retry.content = "[]";
        tester->executeWaitVerifyContent(retry);

        SData queryJob("QueryJob");
        queryJob["jobID"] = jobID;
        const auto saved = tester->executeWaitVerifyContentTable(queryJob);
        ASSERT_EQUAL(saved.at("state"), "QUEUED");
        ASSERT_TRUE(JSON::Value::parse(saved.at("data")) == JSON::Value::parse(data));
        ASSERT_EQUAL(tester->readDB("SELECT nextRun > DATETIME('now', '+20 seconds') FROM jobs WHERE jobID = " + SQ(jobID) + ";"), "1");
    }

    // Cannot retry with a negative delay
    void negativeDelay()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["delay"] = "-5";
        tester->executeWaitVerifyContent(command, "402 Must specify a non-negative delay when retrying");
    }

    // Retry with a positive delay and confirm nextRun is updated appropriately
    void positiveDelay()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get a timestamp from before we update nextRun.
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        string minimumLastRun = result[0][0];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["delay"] = "5";
        tester->executeWaitVerifyContent(command);

        // Get a timestamp from after we update nextRun.
        tester->readDB("SELECT DATETIME();", result);
        string maximumLastRun = result[0][0];

        // Get the actual value of nextRun.
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        string actualNextRun = result[0][0];

        // Because nextRun is updated during RetryJob based on the *current time*, we don't know exactly what it should
        // be, but we do have two values that can't be more/less than this, so make sure it falls in this range.
        time_t minimumLastRunTime = JobTestHelper::getTimestampForDateTimeString(minimumLastRun);
        time_t maximumLastRunTime = JobTestHelper::getTimestampForDateTimeString(maximumLastRun);
        time_t actualNextRunTime = JobTestHelper::getTimestampForDateTimeString(actualNextRun);

        double timeFromStart = difftime(actualNextRunTime, minimumLastRunTime);
        double timeFromEnd = difftime(actualNextRunTime, maximumLastRunTime);

        // Time from end must be <= 5, time from start must be >= 5.
        ASSERT_TRUE(timeFromStart >= 5);
        ASSERT_TRUE(timeFromEnd <= 5);
    }

    // Retry with too large of a delay
    void delayError()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the nextRun value
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_FALSE(result.empty());

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["delay"] = "100000000";
        tester->executeWaitVerifyContent(command, "402 Malformed delay");
    }

    // Retry a job with a repeat
    void hasRepeat()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "STARTED, +1 HOUR";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun is in 1 hour
        SQResult result;
        tester->readDB("SELECT lastRun, nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        time_t createdTime = JobTestHelper::getTimestampForDateTimeString(result[0][0]);
        time_t nextRunTime = JobTestHelper::getTimestampForDateTimeString(result[0][1]);
        ASSERT_EQUAL(difftime(nextRunTime, createdTime), 3600);
    }

    // Retry a job with a repeat that uses the custom "START OF HOUR" modifier
    void hasRepeatStartOfHour()
    {
        uint64_t now = STimeNow();

        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "SCHEDULED, START OF DAY, +5 MINUTES, START OF HOUR";
        command["firstRun"] = SComposeTime("%Y-%m-%d %H:%M:%S", now);
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun is at the beginning of the day and not 5 minutes after
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result.size(), 1);
        ASSERT_EQUAL(result[0][0], SComposeTime("%Y-%m-%d 00:00:00", now));
    }

    // Same as hasRepeatStartOfHour but "START OF HOUR" is not last, to confirm it works when not last.
    void hasRepeatStartOfHourNotLast()
    {
        uint64_t now = STimeNow();

        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "SCHEDULED, START OF DAY, +30 MINUTES, START OF HOUR, +5 MINUTES";
        command["firstRun"] = SComposeTime("%Y-%m-%d %H:%M:%S", now);
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun is at the beginning of the day and not 5 minutes after
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result.size(), 1);
        ASSERT_EQUAL(result[0][0], SComposeTime("%Y-%m-%d 00:05:00", now));
    }

    // A short-interval SCHEDULED repeat whose window was missed (eg, after an outage) skips the missed cycles
    // and re-anchors to the next slot on its own phase, not to a single bunched-up "now".
    void hasRepeatScheduledMissedWindowReanchors()
    {
        uint64_t now = STimeNow();
        const string firstRun = SComposeTime("%Y-%m-%d %H:%M:%S", now - 3600 * STIME_US_PER_S);

        // Create the job scheduled an hour in the past.
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "SCHEDULED, +30 SECONDS";
        command["firstRun"] = firstRun;
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get a timestamp from before we reschedule.
        SQResult result;
        tester->readDB("SELECT DATETIME();", result);
        time_t minimumTime = JobTestHelper::getTimestampForDateTimeString(result[0][0]);

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // Get a timestamp from after we reschedule.
        tester->readDB("SELECT DATETIME();", result);
        time_t maximumTime = JobTestHelper::getTimestampForDateTimeString(result[0][0]);

        // nextRun is the first future slot (in (now, now + 30]) and stays on firstRun's 30-second phase,
        // rather than being left in the past or bunched onto a single second.
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        time_t actualNextRun = JobTestHelper::getTimestampForDateTimeString(result[0][0]);
        time_t firstRunTime = JobTestHelper::getTimestampForDateTimeString(firstRun);
        ASSERT_TRUE(difftime(actualNextRun, minimumTime) > 0);
        ASSERT_TRUE(difftime(actualNextRun, maximumTime) <= 30);
        ASSERT_EQUAL(static_cast<int64_t>(difftime(actualNextRun, firstRunTime)) % 30, 0);
    }

    // A SCHEDULED repeat longer than the re-anchor threshold keeps its scheduled time even when missed,
    // since long-interval jobs may need to run on a specific calendar date.
    void hasRepeatScheduledLongIntervalNotReanchored()
    {
        uint64_t now = STimeNow();
        const string firstRun = SComposeTime("%Y-%m-%d %H:%M:%S", now - 10 * 3600 * STIME_US_PER_S);

        // Create the job scheduled ten hours in the past.
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "SCHEDULED, +5 HOURS";
        command["firstRun"] = firstRun;
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // nextRun stays at firstRun + 5 hours (still in the past), not re-anchored to now.
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        time_t firstRunTime = JobTestHelper::getTimestampForDateTimeString(firstRun);
        time_t actualNextRun = JobTestHelper::getTimestampForDateTimeString(result[0][0]);
        ASSERT_EQUAL(difftime(actualNextRun, firstRunTime), 5 * 3600);
    }

    // A SCHEDULED repeat with a snapping modifier (eg START OF HOUR) keeps its rounded cadence; arithmetic
    // re-anchoring would shift it off the hour, so it is left to catch up on its own.
    void hasRepeatScheduledSnappingModifierNotReanchored()
    {
        uint64_t now = STimeNow();
        // Pin the minutes to :30 so the snapped scheduled run differs from any arithmetic re-anchor.
        const string firstRun = SComposeTime("%Y-%m-%d %H", now - 2 * 3600 * STIME_US_PER_S) + ":30:00";

        // Create the job scheduled in the past.
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "SCHEDULED, +1 HOUR, START OF HOUR";
        command["firstRun"] = firstRun;
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // nextRun is the snapped scheduled time (top of the hour after firstRun), not an off-hour arithmetic slot.
        SQResult result;
        tester->readDB("SELECT STRFTIME('%Y-%m-%d %H:00:00', DATETIME('" + firstRun + "', '+1 HOUR'));", result);
        const string expectedNextRun = result[0][0];
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], expectedNextRun);
    }

    // A ReceiptScan-shaped job (retryAfter + a short SCHEDULED repeat) re-anchors off its original scheduled
    // time. GetJob stashes the original (past) nextRun in data, so the missed window must be detected against
    // that rather than the failure-check time GetJob wrote to nextRun.
    void hasRetryAfterScheduledMissedWindowReanchors()
    {
        uint64_t now = STimeNow();
        const string firstRun = SComposeTime("%Y-%m-%d %H:%M:%S", now - 3600 * STIME_US_PER_S);

        // Create the job scheduled an hour in the past.
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "SCHEDULED, +30 SECONDS";
        command["retryAfter"] = "+10 MINUTES";
        command["firstRun"] = firstRun;
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job; for retryAfter + SCHEDULED this stores the original (past) nextRun in data.
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Get a timestamp from before we reschedule.
        SQResult result;
        tester->readDB("SELECT DATETIME();", result);
        time_t minimumTime = JobTestHelper::getTimestampForDateTimeString(result[0][0]);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // Get a timestamp from after we reschedule.
        tester->readDB("SELECT DATETIME();", result);
        time_t maximumTime = JobTestHelper::getTimestampForDateTimeString(result[0][0]);

        // nextRun is the first future slot on the original nextRun's phase, not left in the past or bunched on now.
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        time_t actualNextRun = JobTestHelper::getTimestampForDateTimeString(result[0][0]);
        time_t firstRunTime = JobTestHelper::getTimestampForDateTimeString(firstRun);
        ASSERT_TRUE(difftime(actualNextRun, minimumTime) > 0);
        ASSERT_TRUE(difftime(actualNextRun, maximumTime) <= 30);
        ASSERT_EQUAL(static_cast<int64_t>(difftime(actualNextRun, firstRunTime)) % 30, 0);
    }

    // Retry job in RUNQUEUED state
    void inRunqueuedState()
    {
        // Create a job
        SData command("CreateJob");
        command["name"] = "job";
        command["retryAfter"] = "+1 SECOND";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Confirm the job is in RUNQUEUED
        SQResult result;
        tester->readDB("SELECT state FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], "RUNQUEUED");

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        tester->executeWaitVerifyContent(command);

        // Confrim the job is back in the QUEUED state
        tester->readDB("SELECT state FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], "QUEUED");
    }

    // Confirm nextRun is updated appropriately
    void simplyRetryWithNextRun()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        const string nextRun = getTimeInFuture(10);
        command["nextRun"] = nextRun;
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun updated correctly
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], nextRun);
    }

    // Update the name and priority
    void changeNameAndPriority()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["jobPriority"] = "500";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it passing name and priority
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["name"] = "newName";
        command["jobPriority"] = "1000";
        command["nextRun"] = getTimeInFuture(10);
        tester->executeWaitVerifyContent(command);

        // Confirm the data updated
        SQResult result;
        tester->readDB("SELECT name, priority FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], "newName");
        ASSERT_EQUAL(result[0][1], "1000");
    }

    void changeName()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["jobPriority"] = "500";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it passing only name
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["name"] = "newName";
        command["nextRun"] = getTimeInFuture(10);
        tester->executeWaitVerifyContent(command);

        // Confirm the data updated
        SQResult result;
        tester->readDB("SELECT name, priority FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], "newName");
        ASSERT_EQUAL(result[0][1], "500");
    }

    void changePriority()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["jobPriority"] = "500";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it passing only priority
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["jobPriority"] = "1000";
        command["nextRun"] = getTimeInFuture(10);
        tester->executeWaitVerifyContent(command);

        // Confirm the data updated
        SQResult result;
        tester->readDB("SELECT name, priority FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], "job");
        ASSERT_EQUAL(result[0][1], "1000");
    }

    // Repeat should take precedence over nextRun
    void hasRepeatWithNextRun()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "STARTED, +1 HOUR";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["nextRun"] = "2017-09-07 23:11:11";
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun is in 1 hour, not in the given nextRun time
        SQResult result;
        tester->readDB("SELECT lastRun, nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result.size(), 1);
        ASSERT_FLOAT_EQUAL(difftime(JobTestHelper::getTimestampForDateTimeString(result[0][1]), JobTestHelper::getTimestampForDateTimeString(result[0][0])), 3600);
    }

    // Repeat should take precedence over delay
    void hasRepeatWithDelay()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "STARTED, +1 HOUR";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        command["delay"] = "5";
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun is in 1 hour, not in the 5 second delay
        SQResult result;
        tester->readDB("SELECT lastRun, nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result.size(), 1);
        ASSERT_FLOAT_EQUAL(difftime(JobTestHelper::getTimestampForDateTimeString(result[0][1]), JobTestHelper::getTimestampForDateTimeString(result[0][0])), 3600);
    }

    void hasRepeatWithNextRunIgnoreRepeat()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        command["repeat"] = "STARTED, +1 HOUR";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        string nextRun = getTimeInFuture(10);
        command["nextRun"] = nextRun;
        command["ignoreRepeat"] = "true";
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun is the given nextRun time, not in 1 hour
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result.size(), 1);
        ASSERT_EQUAL(result[0][0], nextRun);
    }

    // nextRun should take precedence over delay
    void hasDelayAndNextRun()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob";
        command["jobID"] = jobID;
        const string nextRun = getTimeInFuture(10);
        command["nextRun"] = nextRun;
        command["delay"] = "900";
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun updated correctly
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], nextRun);
    }

    // Retry the job with HTTP
    void simpleRetryWithHttp()
    {
        // Create the job
        SData command("CreateJob");
        command["name"] = "job";
        STable response = tester->executeWaitVerifyContentTable(command);
        string jobID = response["jobID"];

        // Get the job
        command.clear();
        command.methodLine = "GetJob";
        command["name"] = "job";
        tester->executeWaitVerifyContent(command);

        // Retry it
        command.clear();
        command.methodLine = "RetryJob / HTTP/1.1";
        command["jobID"] = jobID;
        const string nextRun = getTimeInFuture(10);
        command["nextRun"] = nextRun;
        tester->executeWaitVerifyContent(command);

        // Confirm nextRun updated correctly
        SQResult result;
        tester->readDB("SELECT nextRun FROM jobs WHERE jobID = " + jobID + ";", result);
        ASSERT_EQUAL(result[0][0], nextRun);
    }

    string getTimeInFuture(int numSeconds)
    {
        time_t t = time(0);
        char buffer[26];
        t = t + numSeconds;
        struct tm* tm = localtime(&t);

        strftime(buffer, 26, "%Y-%m-%d %H:%M:%S", tm);
        return buffer;
    }
} __RetryJobTest;
