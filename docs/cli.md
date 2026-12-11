---
layout: default
---

# Bedrock -- Command line options
To see a full list of Bedrock's configuration options, just run `bedrock -?` on the command line:

	$ bedrock -?
	Usage:
	------
	bedrock [-? | -h | -help]
	bedrock -version
	bedrock [-clean] [-v] [-db <filename>] [-serverHost <host:port>] [-nodeHost <host:port>] [-nodeName <name>] [-peerList <list>] [-priority <value>] [-plugins <list>] [-cacheSize <kb>] [-workerThreads <#>] [-versionOverride <version>]

	Common Commands:
	----------------
	-?, -h, -help               Outputs instructions and exits
	-version                    Outputs version and exits
	-v                          Enables verbose logging
	-clean                      Recreate a new database from scratch
	-versionOverride <version>  Pretends to be a different version when talking to peers
	-db             <filename>  Use a database with the given name (default 'bedrock.db')
	-serverHost     <host:port> Listen on this host:port for cluster connections (default 'localhost:8888')
	-nodeName       <name>      Name this specfic node in the cluster as indicated (defaults to the value of $hostname)
	-nodeHost       <host:port> Listen on this host:port for connections from other nodes
	-peerList       <list>      See below
	-priority       <value>     See '-peerList Details' below (defaults to 100)
	-plugins        <list>      Enable these plugins (defaults to 'status,db,jobs,cache')
	-cacheSize      <kb>        number of KB to allocate for a page cache (defaults to 1GB)
	-workerThreads  <#>         Number of worker threads to start (min 1, defaults to number of CPU cores)
	-queryLog       <filename>  Set the query log filename (default 'queryLog.csv', SIGUSR2/SIGQUIT to enable/disable)
	-maxJournalSize <#commits>  Number of commits to retainin the historical journal (default 1000000)
	-hctreeExperimentalMode        Enable HC-Tree journal commits for both leaders and followers
	-parallelCommits               Enable concurrent leader commits, native live dependencies, and parallel follower replay on experimental HC-Tree nodes (default: off)

	Quick Start Tips:
	-----------------
	In a hurry?  Just run 'bedrock -clean' the first time, and it'll create a new database called 'bedrock.db', then use all the defaults listed above.  (After the first time, leave out the '-clean' to reuse the same database.)  Once running, you can verify it's working using NetCat to manualy send a Ping request as follows:

	$ bedrock -clean &
	$ nc local 8888
	Ping

	200 OK

	-peerList Details:
	------------------
	The -peerList parameter enables you to configure multiple Bedrock nodes into a redundant cluster.  Bedrock supports any number of nodes: simply start each node with a comma-separated list of the '-nodeHost' of all other nodes.  You can safely send any command to any node.  Some best practices:

	- Put each Bedrock node on a different server.

	- Assign each node a different priority (greater than 0).  The highest priority node will be the 'leader', which will coordinate distributed transactions.

## HC-Tree experimental mode

With `-hctreeExperimentalMode`, HC-Tree nodes write leader and follower commits to `hct_journal` and do not create legacy journal tables. Existing legacy tables remain readable for synchronization. This is a one-way transition: once `hct_journal` exists, starting without the flag aborts with "cannot downgrade from hct_journal, restore from backup". To run without the flag again, restore a backup that has no `hct_journal`.

Experimental HC-Tree leaders serialize commits unless started with `-parallelCommits`. With that flag, ordinary transactions can commit in parallel. A blocking writer excludes other commits from before it opens its snapshot until it commits or rolls back. Other transactions can still read and stage writes; only writers entering prepare wait for the gate.

The leader always broadcasts completed commits in ID order. By default each live message requires the preceding commit (`ID - 1`). With `-parallelCommits`, an experimental HC-Tree leader instead sends SQLite's actual dependency. An experimental HC-Tree follower stores the dependency it receives. Its own `-parallelCommits` flag allows it to replay independent live and catch-up commits concurrently. Without the flag it waits for the next ID, as WAL2 and non-experimental HC-Tree followers always do.

With parallel commits enabled, plugin prepare callbacks can run concurrently. A sequence number assigned by a callback does not establish the order in which the transactions will commit.

On first initialization, the newest legacy commit is moved atomically into `hct_journal`, preserving older legacy history. With no legacy history, HC-Tree starts at its initial CID 1. Legacy-only databases also create a blank entry at ID 1, so new databases in either mode start normal commits at ID 2. Subsequent startups reuse the journal without rebasing it.

Before becoming leader, the node requires a contiguous HC-Tree journal and, if legacy entries remain, the newest legacy ID must be exactly one less than the oldest HC-Tree CID. An unsupported boundary aborts the node. The background deleter preserves that boundary until legacy history is fully drained, then trims HC-Tree history in CID order. Promotion itself does not prune journal entries.
