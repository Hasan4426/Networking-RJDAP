# Netem loss Testing Documentation

## 1. Overview

This document describes the testing environment, network impairment configuration, experiment automation, and results collected for the RJDAP distributed task-processing system.

The testing focused on two scenarios:

- **Baseline:** Normal UDP communication without artificial network impairment.
- **Severe Loss:** UDP packet loss configured at 10% using Linux Traffic Control (`tc netem`).

Each scenario was executed five times, with four workers processing 1,000 tasks per run.

## 2. Testing Environment

The experiments were conducted using Ubuntu under Windows Subsystem for Linux 2 (WSL2).

| Component | Configuration |
|---|---|
| Operating system | Ubuntu on WSL2 |
| Communication protocol | UDP |
| Server address | `127.0.0.1:1111` |
| Number of workers | 4 |
| Total tasks per run | 1,000 |
| Maximum application packet size | 512 bytes |
| Network impairment tool | Linux `tc netem` |
| Packet capture tool | `tcpdump` |
| Packet analysis tool | `tshark` |
| Experiment automation | Bash and Python |

The server and workers ran locally, communicating through the loopback interface (`lo`).

## 3. Testing Utilities

The `testing/` directory contains the following utilities:

### `netem.sh`

Configures and removes network impairment using Linux Traffic Control.

Supported commands:

- `apply baseline`: Removes existing impairment, leaving the network unrestricted by this script.
- `apply loss10 [seed]`: Applies 10% UDP packet loss using the specified seed.
- `remove`: Removes the configured traffic-control queue discipline.
- `show`: Displays the active queue disciplines, filters, and packet statistics.

The impairment is restricted to UDP traffic involving port `1111` on the loopback interface. Both source-port and destination-port traffic are matched, allowing packets in both communication directions to be affected.

Example commands:

```bash
# Apply baseline configuration
./testing/netem.sh apply baseline

# Apply 10% packet loss with seed 1001
./testing/netem.sh apply loss10 1001

# Inspect the configuration
./testing/netem.sh show

# Remove network impairment
./testing/netem.sh remove
```

The `loss10` configuration uses:

```bash
netem limit 10000 loss 10% seed 1001
```

If the installed `tc` version does not support the seed option, the script falls back to an unseeded 10% loss configuration.

### `run_experiments.sh`

Automates experiment execution. It:

1. Creates a timestamped results directory.
2. Records environment and source-code information.
3. Applies the selected network scenario.
4. Starts packet capture using `tcpdump`.
5. Starts the server.
6. Launches four workers.
7. Waits for the server to finish processing.
8. Stops the workers and packet capture.
9. Collects metrics from the generated logs.
10. Generates CSV summaries.

### `collect.py`

Extracts experiment metrics from server and worker logs and stores them in CSV files.

The collected metrics include:

- Number of completed tasks.
- Total completion time.
- Number of reassigned tasks.
- Number of duplicate results dropped.
- Mean worker idle time.
- Duplicate task executions.
- Double-counted results.
- Number of packets dropped by Netem.
- Observed packet-loss percentage.

The collector also evaluates each run against the configured acceptance conditions and marks it as `PASS` or `FAIL`.

## 4. Running the Experiments

Five runs were performed for each scenario.

To execute both scenarios:

```bash
./testing/run_experiments.sh all 5
```

To execute only the baseline scenario:

```bash
./testing/run_experiments.sh baseline 5
```

To execute only the severe-loss scenario:

```bash
./testing/run_experiments.sh loss10 5
```

Each run uses a different seed, starting from the configured base seed. The default base seed is `1000`, producing seeds `1001` through `1005`.

The results are saved in a timestamped directory under:

```text
testing/results/
```

Each run directory contains server and worker logs, network configuration and statistics, and a packet capture file (`capture.pcap`).

## 5. Experiment Results

All ten official experiment runs completed successfully, processing all 1,000 tasks.

### 5.1 Baseline Results

All five baseline runs passed.

| Metric | Minimum | Median | Maximum |
|---|---:|---:|---:|
| Completion time (seconds) | 12.331 | 12.639 | 13.041 |
| Reassigned tasks | 0 | 0 | 0 |
| Duplicate results dropped | 0 | 0 | 0 |
| Mean worker idle time (ms) | 8791.932 | 8924.395 | 9197.641 |
| Duplicate task executions | 0 | 0 | 0 |

**Observations:**

- All five runs completed 1,000 tasks.
- No task reassignment was required.
- No duplicate task executions were observed.
- No duplicate results needed to be dropped.
- All runs completed without artificial packet loss.

### 5.2 Severe Loss Results

All five severe-loss runs passed.

| Metric | Minimum | Median | Maximum |
|---|---:|---:|---:|
| Completion time (seconds) | 84.783 | 90.795 | 106.140 |
| Reassigned tasks | 91 | 104 | 126 |
| Duplicate results dropped | 34 | 46 | 52 |
| Mean worker idle time (ms) | 71936.512 | 77691.984 | 91172.558 |
| Duplicate task executions | 6 | 10 | 14 |
| Observed packet loss (%) | 8.80 | 9.31 | 10.54 |

**Observations:**

- All five runs completed all 1,000 tasks despite packet loss.
- Task reassignment occurred when workers did not successfully deliver results within the server's timeout.
- Duplicate result messages were received and handled by the server.
- No results were counted more than once.
- The measured packet-loss percentages were close to the configured 10%.

### 5.3 Baseline vs. Severe Loss

| Metric | Baseline Median | Severe Loss Median |
|---|---:|---:|
| Completion time (seconds) | 12.639 | 90.795 |
| Reassigned tasks | 0 | 104 |
| Duplicate results dropped | 0 | 46 |
| Duplicate task executions | 0 | 10 |
| Mean worker idle time (ms) | 8924.395 | 77691.984 |

Severe packet loss significantly increased completion time, task reassignment, duplicate message handling, and worker idle time.

The median completion time under severe loss was approximately 7.18 times the baseline median.

## 6. Exactly-Once Result Handling

The severe-loss experiments tested the system's ability to handle result retransmissions without counting the same task result multiple times.

When a worker does not receive an acknowledgment, it may retransmit its result. The server checks whether the task has already been completed.

- If the task has not been completed, the result is accepted and the task is marked complete.
- If the task has already been completed, the duplicate result is dropped and an acknowledgment is sent again.

Across all five severe-loss runs:

- All 1,000 tasks were completed.
- Duplicate result messages were detected and dropped.
- The measured number of double-counted results remained zero.

Some duplicate task executions occurred because a task could be reassigned while its original worker was still processing it. This is different from accepting or counting a result more than once.

The results therefore support exactly-once result acceptance under the tested conditions, rather than guaranteeing exactly-once task execution.

## 7. Packet Captures

Packet captures were generated using `tcpdump` for each experiment run.

The captures contain UDP traffic involving port `1111` on the loopback interface.

Each run's capture is stored as:

```text
capture.pcap
```

These files can be inspected using:

```bash
tcpdump -nn -r capture.pcap
```

Or opened in Wireshark for packet-level analysis.

The captured traffic can be used to examine UDP communication, retransmissions, acknowledgments, and the effects of network impairment.

## 8. Conclusion

The experiments demonstrate that the RJDAP system successfully processed all 1,000 tasks across both baseline and severe packet-loss conditions.

Under baseline conditions, all tasks completed without reassignment or duplicate executions.

Under severe packet loss, the system experienced increased completion time and task reassignment, while still completing all tasks and preventing duplicate result messages from being counted more than once.

The five runs per scenario provide repeatable measurements of the system's behavior under the tested network conditions.