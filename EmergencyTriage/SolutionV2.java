package EmergencyTriage;
import java.util.*;



public class SolutionV2 {

    enum Severity {
        CRITICAL,
        MEDIUM,
        LOW
    }

    enum RequestState {
        CREATED,
        WAITING,
        IN_TREATMENT,
        COMPLETED,
        CANCELLED,
        FAILED
    }

    enum DoctorState {
        AVAILABLE,
        OCCUPIED,
        NOT_AVAILABLE
    }

    // ==========================================
    // ENTITIES
    // ==========================================

    record Patient(int id, String name, int age) {}

    static class Doctor {

        final int id;
        final String name;

        DoctorState state;
        long nextAvailableTime;

        Doctor(int id, String name) {
            this.id = id;
            this.name = name;
            this.state = DoctorState.AVAILABLE;
        }
    }

    static class TreatmentRequest {

        final long requestId;
        final Patient patient;
        final Severity severity;
        final long arrivalTime;
        final long duration;

        RequestState state;

        TreatmentRequest(
                long requestId,
                Patient patient,
                Severity severity,
                long arrivalTime,
                long duration) {

            this.requestId = requestId;
            this.patient = patient;
            this.severity = severity;
            this.arrivalTime = arrivalTime;
            this.duration = duration;

            this.state = RequestState.CREATED;
        }
    }

    record ActiveTreatment(
            TreatmentRequest request,
            Doctor doctor,
            long startTime,
            long endTime) {}

    record TreatmentRecord(
            long requestId,
            int patientId,
            int doctorId,
            Severity severity,
            long arrivalTime,
            long startTime,
            long endTime,
            RequestState state) {}

    // ==========================================
    // EMERGENCY SYSTEM
    // ==========================================

    static class EmergencySystem implements AutoCloseable {

        private final Object lock = new Object();

        private boolean running;
        private boolean started;
        private boolean closed;

        private Thread schedulerThread;

        private long requestSequence = 0;

        // ======================================
        // STORAGE
        // ======================================

        private final Map<Integer, Doctor> doctors =
                new HashMap<>();

        private final Map<Integer, TreatmentRequest>
                activeRequests = new HashMap<>();

        private final Map<Long, TreatmentRequest>
                allRequests = new HashMap<>();

        private final Map<Integer, List<TreatmentRecord>>
                treatmentRecords = new HashMap<>();

        // ======================================
        // QUEUES
        // ======================================

        private final PriorityQueue<TreatmentRequest>
                futureQueue = new PriorityQueue<>(
                    Comparator
                        .comparingLong(
                            (TreatmentRequest r) -> r.arrivalTime)
                        .thenComparingLong(r -> r.requestId)
                );

        private final PriorityQueue<TreatmentRequest>
                readyQueue = new PriorityQueue<>(
                    Comparator
                        .comparing(
                            (TreatmentRequest r) -> r.severity)
                        .thenComparingLong(r -> r.arrivalTime)
                        .thenComparingLong(r -> r.requestId)
                );

        private final Queue<Doctor> availableDoctors =
                new ArrayDeque<>();

        private final PriorityQueue<ActiveTreatment>
                processingQueue = new PriorityQueue<>(
                    Comparator
                        .comparingLong(ActiveTreatment::endTime)
                        .thenComparingLong(
                            t -> t.request().requestId)
                );

        // ======================================
        // DOCTOR REGISTRATION
        // ======================================

        void registerDoctor(int id, String name) {

            synchronized (lock) {

                ensureOpen();

                if (started) {
                    throw new IllegalStateException(
                            "Register doctors before starting");
                }

                if (doctors.containsKey(id)) {
                    throw new IllegalArgumentException(
                            "Doctor already registered");
                }

                Doctor doctor = new Doctor(id, name);

                doctors.put(id, doctor);
                availableDoctors.offer(doctor);
            }
        }

        // ======================================
        // REQUEST SUBMISSION
        // ======================================

        long submitRequest(
                Patient patient,
                Severity severity,
                long arrivalTime,
                long durationInSeconds) {

            Objects.requireNonNull(patient);
            Objects.requireNonNull(severity);

            if (durationInSeconds <= 0) {
                throw new IllegalArgumentException(
                        "Duration must be positive");
            }

            long duration =
                    Math.multiplyExact(durationInSeconds, 1000L);

            synchronized (lock) {

                ensureOpen();

                if (activeRequests.containsKey(patient.id())) {
                    throw new IllegalStateException(
                            "Patient already has an active request");
                }

                long requestId = ++requestSequence;

                TreatmentRequest request =
                        new TreatmentRequest(
                                requestId,
                                patient,
                                severity,
                                arrivalTime,
                                duration
                        );

                activeRequests.put(patient.id(), request);

                allRequests.put(requestId, request);

                futureQueue.offer(request);

                lock.notifyAll();

                return requestId;
            }
        }

        // ======================================
        // START SCHEDULER
        // ======================================

        void start() {

            synchronized (lock) {

                ensureOpen();

                if (started) {
                    throw new IllegalStateException(
                            "Scheduler already started");
                }

                if (doctors.isEmpty()) {
                    throw new IllegalStateException(
                            "No doctors registered");
                }

                started = true;
                running = true;

                schedulerThread = Thread.ofPlatform()
                        .name("emergency-scheduler")
                        .start(this::schedulePatient);
            }
        }

        // ======================================
        // MAIN SCHEDULER LOOP
        // ======================================

        private void schedulePatient() {

            synchronized (lock) {

                try {

                    while (running) {

                        long now = System.currentTimeMillis();

                        completeTreatments(now);

                        promotePatients(now);

                        assignPatients();

                        waitForNextEvent();
                    }

                } catch (InterruptedException e) {

                    Thread.currentThread().interrupt();

                } finally {

                    running = false;

                    terminateOutstandingRequests();

                    closed = true;

                    lock.notifyAll();
                }
            }
        }

        // ======================================
        // STEP 1: COMPLETE TREATMENTS
        // ======================================

        private void completeTreatments(long now) {

            while (!processingQueue.isEmpty()
                    && processingQueue.peek().endTime() <= now) {

                ActiveTreatment treatment =
                        processingQueue.poll();

                finishTreatment(
                        treatment,
                        RequestState.COMPLETED,
                        treatment.endTime()
                );
            }
        }

        private void finishTreatment(
                ActiveTreatment treatment,
                RequestState terminalState,
                long endTime) {

            TreatmentRequest request = treatment.request();

            Doctor doctor = treatment.doctor();

            request.state = terminalState;

            TreatmentRecord record =
                    new TreatmentRecord(
                            request.requestId,
                            request.patient.id(),
                            doctor.id,
                            request.severity,
                            request.arrivalTime,
                            treatment.startTime(),
                            endTime,
                            terminalState
                    );

            treatmentRecords
                    .computeIfAbsent(
                            request.patient.id(),
                            k -> new ArrayList<>()
                    )
                    .add(record);

            activeRequests.remove(
                    request.patient.id(),
                    request
            );

            doctor.state = DoctorState.AVAILABLE;
            doctor.nextAvailableTime = endTime;

            availableDoctors.offer(doctor);

            lock.notifyAll();
        }

        // ======================================
        // STEP 2: PROMOTE PATIENTS
        // ======================================

        private void promotePatients(long now) {

            while (!futureQueue.isEmpty()) {

                TreatmentRequest request = futureQueue.peek();

                // Lazy removal of cancelled requests
                if (request.state != RequestState.CREATED) {
                    futureQueue.poll();
                    continue;
                }

                if (request.arrivalTime > now) {
                    break;
                }

                futureQueue.poll();

                request.state = RequestState.WAITING;

                readyQueue.offer(request);
            }
        }

        // ======================================
        // STEP 3: ASSIGN PATIENTS
        // ======================================

        private void assignPatients() {

            while (!readyQueue.isEmpty()
                    && !availableDoctors.isEmpty()) {

                long startTime = System.currentTimeMillis();

                // Refresh arrivals before selecting a patient
                promotePatients(startTime);

                TreatmentRequest request = readyQueue.poll();

                // Skip cancelled requests
                if (request.state != RequestState.WAITING) {
                    continue;
                }

                long endTime =
                        Math.addExact(startTime, request.duration);

                Doctor doctor = availableDoctors.poll();

                request.state = RequestState.IN_TREATMENT;

                doctor.state = DoctorState.OCCUPIED;

                doctor.nextAvailableTime = endTime;

                ActiveTreatment treatment =
                        new ActiveTreatment(
                                request,
                                doctor,
                                startTime,
                                endTime
                        );

                processingQueue.offer(treatment);
            }
        }

        // ======================================
        // STEP 4: WAIT FOR NEXT EVENT
        // ======================================

        private void waitForNextEvent()
                throws InterruptedException {

            long nextArrival = futureQueue.isEmpty()
                    ? Long.MAX_VALUE
                    : futureQueue.peek().arrivalTime;

            long nextCompletion = processingQueue.isEmpty()
                    ? Long.MAX_VALUE
                    : processingQueue.peek().endTime();

            long nextEvent = Math.min(
                    nextArrival,
                    nextCompletion
            );

            if (nextEvent == Long.MAX_VALUE) {

                lock.wait();

            } else {

                long delay =
                        nextEvent - System.currentTimeMillis();

                if (delay > 0) {
                    lock.wait(delay);
                }
            }
        }

        // ======================================
        // CANCELLATION
        // ======================================

        boolean cancelRequest(long requestId) {

            synchronized (lock) {

                TreatmentRequest request =
                        allRequests.get(requestId);

                if (request == null) {
                    return false;
                }

                if (request.state != RequestState.CREATED
                        && request.state != RequestState.WAITING) {

                    return false;
                }

                request.state = RequestState.CANCELLED;

                activeRequests.remove(
                        request.patient.id(),
                        request
                );

                // Queue entry is removed lazily.

                lock.notifyAll();

                return true;
            }
        }

        // ======================================
        // STATUS AND HISTORY
        // ======================================

        RequestState getRequestStatus(long requestId) {

            synchronized (lock) {

                TreatmentRequest request =
                        allRequests.get(requestId);

                if (request == null) {
                    throw new IllegalArgumentException(
                            "Unknown request");
                }

                return request.state;
            }
        }

        DoctorState getDoctorStatus(int doctorId) {

            synchronized (lock) {

                Doctor doctor = doctors.get(doctorId);

                if (doctor == null) {
                    throw new IllegalArgumentException(
                            "Unknown doctor");
                }

                return doctor.state;
            }
        }

        List<TreatmentRecord> getTreatmentHistory(int patientId) {

            synchronized (lock) {

                return List.copyOf(
                        treatmentRecords.getOrDefault(
                                patientId,
                                List.of()
                        )
                );
            }
        }

        int getActiveRequestCount() {

            synchronized (lock) {
                return activeRequests.size();
            }
        }

        // Useful for testing without arbitrary Thread.sleep()
        void awaitAllTreatments() throws InterruptedException {

            synchronized (lock) {

                if (!started) {
                    throw new IllegalStateException(
                            "Scheduler not started");
                }

                while (!activeRequests.isEmpty()) {
                    lock.wait();
                }
            }
        }

        // ======================================
        // SHUTDOWN
        // ======================================

        private void ensureOpen() {

            if (closed) {
                throw new IllegalStateException(
                        "Emergency system is closed");
            }
        }

        private void terminateOutstandingRequests() {

            long now = System.currentTimeMillis();

            // Complete treatments that are already due.
            completeTreatments(now);

            // Fail treatments interrupted by shutdown.
            while (!processingQueue.isEmpty()) {

                finishTreatment(
                        processingQueue.poll(),
                        RequestState.FAILED,
                        now
                );
            }

            // Cancel all remaining waiting/future requests.
            for (TreatmentRequest request :
                    activeRequests.values()) {

                request.state = RequestState.CANCELLED;
            }

            activeRequests.clear();
            futureQueue.clear();
            readyQueue.clear();
        }

        @Override
        public void close() {

            Thread thread;

            synchronized (lock) {

                if (!closed) {

                    closed = true;
                    running = false;

                    if (!started) {
                        terminateOutstandingRequests();
                    }

                    lock.notifyAll();
                }

                thread = schedulerThread;
            }

            // Never join while holding the scheduler lock.
            if (thread != null
                    && thread != Thread.currentThread()) {

                try {
                    thread.join();

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    // ==========================================
    // TEST HARNESS
    // ==========================================

    public static void main(String[] args)
            throws InterruptedException {

        try (EmergencySystem system = new EmergencySystem()) {

            system.registerDoctor(1, "Doctor A");
            system.registerDoctor(2, "Doctor B");

            long now = System.currentTimeMillis();

            Patient p1 = new Patient(1, "Patient A", 30);
            Patient p2 = new Patient(2, "Patient B", 45);
            Patient p3 = new Patient(3, "Patient C", 25);
            Patient p4 = new Patient(4, "Patient D", 60);
            Patient p5 = new Patient(5, "Patient E", 50);

            long r1 = system.submitRequest(
                    p1, Severity.LOW, now, 2);

            long r2 = system.submitRequest(
                    p2, Severity.CRITICAL, now, 3);

            long r3 = system.submitRequest(
                    p3, Severity.MEDIUM, now, 2);

            long r4 = system.submitRequest(
                    p4, Severity.CRITICAL, now, 4);

            long r5 = system.submitRequest(
                    p5, Severity.LOW, now, 1);

            // Test duplicate request
            try {
                system.submitRequest(
                        p1, Severity.CRITICAL, now, 1);

                throw new AssertionError(
                        "Duplicate request was accepted");

            } catch (IllegalStateException e) {
                System.out.println("Duplicate request rejected");
            }

            // Test cancellation
            if (!system.cancelRequest(r5)) {
                throw new AssertionError("Cancellation failed");
            }

            system.start();

            system.awaitAllTreatments();

            System.out.println("\nFinal request states:");

            for (long id : List.of(r1, r2, r3, r4, r5)) {

                System.out.println(
                        "Request " + id + ": "
                                + system.getRequestStatus(id)
                );
            }

            System.out.println("\nTreatment records:");

            for (Patient patient : List.of(p1, p2, p3, p4, p5)) {

                for (TreatmentRecord record :
                        system.getTreatmentHistory(patient.id())) {

                    System.out.printf(
                            "Patient %d | Doctor %d | %s"
                            + " | Start: %dms | End: %dms%n",
                            record.patientId(),
                            record.doctorId(),
                            record.severity(),
                            record.startTime() - now,
                            record.endTime() - now
                    );
                }
            }

            // Verify all non-cancelled requests completed.
            for (long id : List.of(r1, r2, r3, r4)) {

                if (system.getRequestStatus(id)
                        != RequestState.COMPLETED) {

                    throw new AssertionError(
                            "Treatment did not complete");
                }
            }

            if (system.getRequestStatus(r5)
                    != RequestState.CANCELLED) {

                throw new AssertionError(
                        "Invalid cancellation state");
            }

            System.out.println("\nAll basic checks passed.");
        }
    }
}