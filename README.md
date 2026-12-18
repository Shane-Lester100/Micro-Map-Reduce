<div align="center">

# Fault-Tolerant MapReduce in Go

**A MapReduce master that finishes the job correctly while workers keep crashing**

![Go](https://img.shields.io/badge/Go-net%2Frpc-00ADD8?logo=go&logoColor=white)
![Fault tolerance](https://img.shields.io/badge/fault%20tolerance-worker%20failures-555555)
![Context](https://img.shields.io/badge/built-2019--2020-555555)

</div>

MapReduce splits a large job into small map and reduce tasks and spreads them across workers. The hard part isn't the splitting. It's finishing with exactly the right output when workers die mid-run, or stop answering but keep running. This master keeps its own queue of outstanding jobs, checks that a worker is alive before handing it work, checks each job's output files before counting the job as done, and puts anything that failed or came back incomplete back in the queue.

## At a glance
| | |
|---|---|
| **Problem** | Run a MapReduce job to completion, with output that exactly matches the input, while workers fail partway through. |
| **Approach** | A master with a FIFO job queue runs all map jobs, then all reduce jobs, over RPC. It pings a worker before each job, and after each job it looks for the files that job should have produced. Missing output means the job goes back in the queue. |
| **Tests** | A job-queue test, a basic run, one failing worker, and a "many failures" run where two new workers join every second and each dies after 10 jobs. Each run pushes 100,000 numbers through 100 map jobs and 50 reduce jobs and checks every line of the output. |
| **Stack** | Go, `net/rpc` over Unix sockets, goroutines and channels |
| **Context** | Built in 2019 for my Hunter College capstone, supervised by Dr. Soumik Dey and guided by MIT's 6.824 distributed-systems labs, then reworked in 2020. The test harness, RPC plumbing and worker follow the lab's starter code. The master, the job queue and the failure handling are mine. |

## How this repo was made
I built this for my Hunter College capstone in 2019, supervised by Dr. Soumik Dey, and reworked it in 2020. The code is unchanged since. I wrote this README together with Claude in 2026.

## How it works
```mermaid
sequenceDiagram
    participant M as Master
    participant Q as Job queue
    participant W as Worker
    W->>M: Register
    M->>Q: Fill with map jobs 0..99
    M->>Q: Dequeue next job
    M->>W: IsAlive?
    W-->>M: OK
    M->>W: DoJob(map, job 7)
    W-->>M: done
    M->>M: Check job 7's output files
    Note over M,Q: Files missing or worker dead: re-queue job 7
    M->>Q: Fill with reduce jobs 0..49 after all maps finish
```
1. **Registration.** Workers register with the master as they start. New workers can join at any time, including in the middle of a run.
2. **Scheduling.** The master fills the queue with every map job, hands one to each worker in parallel, and gives a worker its next job as soon as it reports back.
3. **Liveness check.** Before sending a job, the master pings the worker. A dead worker is marked as dead, and its job goes back in the queue.
4. **Output check.** A finished map job must leave one intermediate file per reduce job, and a finished reduce job must leave one result file. If they aren't there, the job is re-queued, so a worker that died mid-job can't leave a gap in the output.
5. **Phases.** Reduce starts only after every map job is done and verified. Then the master shuts the workers down and collects how many jobs each one ran.

## Tests
| Test | What it checks |
|---|---|
| `TestQueue` | The job queue fills, dequeues in order and re-queues correctly. |
| `TestBasic` | Two healthy workers process 100,000 numbers. Every output line must match the sorted input, and every worker must have done some work. |
| `TestOneFailure` | One of the two workers dies after 10 jobs. The output must still be complete and correct. |
| `TestManyFailures` | Two new workers join every second, and each one dies after 10 jobs. The output must still be complete and correct. |

The 2020 notes below record the core logic as complete and tested against repeated worker failures. `src/debug_mr.txt` is the log from one full run.

## Run the tests
The code predates Go modules and uses only the standard library, so the tests run in GOPATH mode.
```bash
git clone https://github.com/Shane-Lester100/Micro-Map-Reduce.git
cd Micro-Map-Reduce
export GOPATH="$(mktemp -d)" GO111MODULE=off
mkdir -p "$GOPATH/src"
cp -r src "$GOPATH/src/mapreduce"
cd "$GOPATH/src/mapreduce" && go test
```

## Project structure
```text
src/
├── master.go          # scheduling, liveness checks, output checks, re-queuing
├── jobqueue.go        # FIFO queue of outstanding job IDs
├── mapper_reducer.go  # pluggable map and reduce functions: word count and the test set
├── mapreduce.go       # job setup, splitting input files, merging results
├── worker.go          # worker process: registers, runs jobs, can be told to fail
├── common.go          # RPC types and helpers
├── test_test.go       # the four tests above
└── debug_mr.txt       # step-by-step log from a test run
```

## Design decisions
- **Trust the files, not the reply.** A worker can finish a job and die before answering, or answer without finishing. Checking for the expected output files is what decides whether a job is done.
- **Re-running a job is safe.** Map and reduce jobs produce the same files every time they run, so a job that runs twice doesn't corrupt the result.
- **One queue, two phases.** Reduce waits for every map job to be verified, which keeps the bookkeeping simple at the cost of some idle time between phases.
- **The master isn't fault tolerant.** If the master dies, the run is lost. Replicating the master is a much harder problem, which is what the later labs (primary-backup replication) take on.

## What I'd do next
- Accept in-memory data structures as input instead of text files.
- Use a heartbeat with a timeout instead of a ping before each job, so a worker that hangs mid-job is caught sooner.
- Port the framework to C so it could be called from C, C++ and Python, which is where the original 2020 idea had the most value.

---
<sub>Built by <b>Shane Lester</b>, data analytics director building AI products for pricing, billing and data quality. <a href="https://www.linkedin.com/in/shane-l">LinkedIn</a> · <a href="https://github.com/Shane-Lester100">GitHub</a></sub>

<details>
<summary><b>Original README (2020)</b></summary>

# Micro Map Reduce

The Map-Reduce framework was originally designed and implemented at Google to handle massive amounts of data processing for its search engine. The original Map-Reduce framework abstracts away complex and error-prone code for Google scale parallel processing jobs by distributing Map and Reduce code across cheap commodity hardware. Using the constraints of Map and Reduce, simple code could be written that would otherwise be extraordinarily complex.

But what if the idea of using Map and Reduce jobs can solve more general coding problems that have nothing to do with large scale data processing? That is what the Micro Map-Reduce framework attempts to solve.

Think about it: If parallel code is always difficult to write what if a framework existed that could be imported into your codebase that could abstract away all parallel programming code no matter the use case?

This framework does this by implementing a Map-Reduce interface over multi-threaded code rather than over commodity hardware. This allows for any job, not just massive parallel processing jobs, to be written in terms of Map and Reduce to simplify a codebase.

This improves code performance drastically by taking advantage of multi-threaded programming, dramatically simplifies the codebase by abstracting away complex multi-threaded programming for any kind of job, and overall speeds up a team's workflow by not having to waste time on writing and debugging complex multi-threaded code.

## Current State Of Project and Limitations

All of the core logic is completely implemented and heavily tested for multiple worker failures.

One further iteration is needed to package the Micro Map-Reduce framework into a useful product. The roadblock is it currently uses text files as inputs, so a simple interface would need to be created so it can take in data structures instead. Also, the codebase could use some organizing and cleaning. This is all simple and easy to implement.

The major limitation to this project in its current state is it was implemented in Golang and not C. Golang's paradigm makes it simple to implement multithreaded programming. That defeats the purpose of the framework. Also, Golang makes it so it can't be easily imported into a different language, where the problem would be viable. This severely limits the Micro Map-Reduce framework's practicality.

For it to be worthwhile, it needs to be re-written in C, and then used in C, C++, and Python (via C). This would make the framework incredibly useful in easily making any complex multiprocessing code very simple in languages where it is very hard (C, C++) or not as practical (Python - no native multithreading).

</details>
