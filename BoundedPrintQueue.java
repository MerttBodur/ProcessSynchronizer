import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.Semaphore;

public class BoundedPrintQueue {
    private final Deque<PrintJob> jobs = new ArrayDeque<>();
    private final Semaphore empty;
    private final Semaphore full = new Semaphore(0, true);
    private final Semaphore mutex = new Semaphore(1, true);

    public BoundedPrintQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Queue capacity must be positive");
        }
        empty = new Semaphore(capacity, true);
    }
}
