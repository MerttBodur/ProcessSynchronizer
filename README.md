# A Bounded Print Queue with Multiple Clients and Printers

This Java simulation runs client and printer threads against one bounded FIFO queue.
It uses the standard library and runs from the command line.

## Build and run

Use JDK 8 or later. Run these commands from the project directory.

```text
javac -d out Main.java PrintJob.java BoundedPrintQueue.java Client.java Printer.java
java -cp out Main 4 2 3 5 0 20
```

Supply all six arguments in this order.

| Argument | Meaning | Valid values |
|---|---|---|
| `P` | Client threads | Positive integer |
| `C` | Printer threads | Positive integer |
| `K` | Queue capacity | Positive integer |
| `J` | Ordinary jobs per client | Nonnegative integer |
| `productionDelayMs` | Delay per ordinary job before submission | Nonnegative milliseconds |
| `printingDelayMs` | Delay per ordinary job after removal | Nonnegative milliseconds |

## Verify a run

A successful run reports `P × J` ordinary jobs with matching insertion, removal, and
completion counts. It checks each expected ID and verifies FIFO against the queue's
mutation history. The second output line reports peak occupancy, final queue size,
the number of stop jobs, and whether any print intervals overlapped. The final queue
size is zero, and the stop count equals `C`.

These commands cover shutdown with more printers than slots, overlapping printing,
and high contention. The full matrix is in [AGENTS.md](AGENTS.md#10-suggested-test-matrix).

```text
java -cp out Main 3 4 1 0 0 0
java -cp out Main 2 4 8 10 0 50
java -cp out Main 20 20 5 1000 0 0
```

## Synchronization and failures

The queue uses an `ArrayDeque` with fair semaphores for empty slots, available jobs,
and exclusive access. `ArrayDeque` provides direct tail insertion and head removal.
Fair semaphore acquisition orders waiting threads at the semaphore's internal
ordering point. FIFO job order comes from the queue, and completion order depends on
printer timing.

The driver enqueues one stop job per printer after all clients have joined, then waits
for every printer before verifying the result. Invalid configuration exits with
status `2`. A worker failure interrupts the driver, which cancels and joins the
remaining workers. Interrupted runs and verification failures exit with status `1`.
Exactly-once guarantees apply to successful runs. The simulation keeps job histories
in memory until verification, so memory use grows with the number of jobs processed.
