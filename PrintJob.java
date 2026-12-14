public final class PrintJob {
    private final String id;
    private final boolean stop;

    private PrintJob(String id, boolean stop) {
        this.id = id;
        this.stop = stop;
    }

    public static PrintJob ordinary(int clientId, int sequenceNumber) {
        if (clientId <= 0 || sequenceNumber <= 0) {
            throw new IllegalArgumentException("Client ID and sequence number must be positive");
        }

        String id = "Client-" + clientId + "-Job-" + sequenceNumber;
        return new PrintJob(id, false);
    }

    public static PrintJob stop() {
        return new PrintJob(null, true);
    }

    /** Returns the ordinary job ID, or null for a stop job. */
    public String getId() {
        return id;
    }

    public boolean isStop() {
        return stop;
    }
}
