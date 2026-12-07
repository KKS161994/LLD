package EmergencyTriage;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

public class Solution {

    static enum Severity {
        CRITICAL,
        MEDIUM,
        LOW,
    }

    static enum PatientState {
        Created,
        Scheudled,
        prcoess,
        treated,
        failed
    }

    static enum DoctorState {
        Available,
        NotAvailable,

    }

    static class Patient {
        final int id;
        final long arrivalTIme;
        final long duration;
        Severity severity;
        final AtomicReference<PatientState> state;

        Patient(int id, long arrivalTime, long duration, Severity severity) {
            this.id = id;
            this.arrivalTIme = arrivalTime;
            this.duration = duration;
            this.severity = severity;
            this.state = new AtomicReference<>();
            this.state.set(PatientState.Created);

        }

        boolean claim() {
            return state.compareAndSet(PatientState.Scheudled, PatientState.prcoess);
        }

    }

    static class Doctor {
        int id;
        AtomicReference<DoctorState> doctorState;
        long nextAvailableTime;

        Doctor(int id) {
            this.id = id;
            this.doctorState.set(DoctorState.Available);
            this.nextAvailableTime = System.currentTimeMillis();
        }

    }

    static class DoctorService {
        Map<Integer, Doctor> doctors = new HashMap<>();

        public Map<Integer, Doctor> getDoctors() {
            return doctors;
        }
    }

    static class TreatmentRecord {
        int patientId, doctorId;
        long arrivalTime, treatedAt, duration;
        Severity severity;
        String state;

        TreatmentRecord(int patientId, int doctorId, long arrival, long treatedAt, long duration, String state) {
            this.patientId = patientId;
            this.doctorId = doctorId;
            this.arrivalTime = arrival;
            this.treatedAt = treatedAt;
            this.duration = duration;
            this.state = state;
        }

    }

    static class EmergencySystem implements Closeable {

        private final Comparator<Patient> futureComparator = new Comparator<Patient>() {

            @Override
            public int compare(Patient patient1, Patient patient2) {
                return Long.compare(patient1.arrivalTIme, patient2.arrivalTIme);

            }

        };
        private final Comparator<Patient> readyComparator = new Comparator<Patient>() {

            @Override
            public int compare(Patient patient1, Patient patient2) {

                if (patient1.severity != patient2.severity)
                    return Integer.compare(patient1.severity.ordinal(), patient2.severity.ordinal());
                return Long.compare(patient1.arrivalTIme, patient2.arrivalTIme);

            }

        };

        private final Comparator<Doctor> doctorsComparator = Comparator
                .comparingLong(d -> d.nextAvailableTime);

        private final Queue<Patient> futureQueue = new PriorityQueue<Patient>(futureComparator);
        private final Queue<Patient> readyQueue = new PriorityQueue<>(readyComparator);
        private final Queue<Doctor> doctorQueue = new PriorityQueue<>(doctorsComparator);
        private final Map<Integer, Integer> doctorToPatient;
        private final Map<Integer, List<TreatmentRecord>> treatmentRecords;

        private final Map<Integer, Patient> patientsMap = new HashMap<>();
        private boolean isRunning;
        private final Object lock;
        private final Thread schedulerThread;
        private DoctorService doctorService;
        private Map<Integer, Doctor> doctors;

        EmergencySystem(DoctorService doctorService) {
            this.doctorService = doctorService;
            this.doctors = this.doctorService.getDoctors();
            isRunning = true;
            doctorToPatient = new HashMap<>();
            doctorQueue.addAll(doctors.values());
            lock = new Object();
            treatmentRecords = new HashMap<>();
            schedulerThread = Thread.ofPlatform().name("doctor-thread").start(this::schedulePatient);

        }

        void requestDoctors(List<Patient> patients) {
            synchronized (lock) {
                for (Patient patient : patients) {

                    if (patientsMap.containsKey(patient.id)) {
                        Patient oldSamePatient = patientsMap.get(patient.id);
                        if (!oldSamePatient.state.get().equals(PatientState.treated)) {
                            continue;
                        }
                    }
                    patientsMap.put(patient.id, patient);
                    futureQueue.add(patient);
                }
            }
        }

        String getPatientStatus(int id) {
            if (!patientsMap.containsKey(id))
                throw new IllegalArgumentException("No such patient");
            return patientsMap.get(id).state.get().toString();
        }

        boolean updatePatientSeverity(int id, Severity severity) {

            if (!patientsMap.containsKey(id))
                throw new IllegalArgumentException("No such patient");
            synchronized (lock) {
                Patient patient = patientsMap.get(id);
                if (patient.state.get().equals(PatientState.prcoess)
                        || patient.state.get().equals(PatientState.prcoess)) {

                    return false;
                }
                patientsMap.get(id).severity = severity;
                return true;
            }
        }

        void schedulePatient() {
            while (true) {
                if (!isRunning)
                    return;
                while (true) {
                    completeTreatment();
                    
                    Patient selectedPatient;
                    long now = System.currentTimeMillis();
                    Doctor doctor;
                    synchronized (lock) {
                        try {

                            while (!futureQueue.isEmpty() && futureQueue.peek().arrivalTIme < now) {
                                selectedPatient = futureQueue.peek();
                                selectedPatient.state.set(PatientState.Scheudled);
                                readyQueue.add(futureQueue.poll());
                            }

                            if (readyQueue.isEmpty()) {
                                lock.wait(futureQueue.peek().arrivalTIme - now);
                                break;
                            }

                            selectedPatient = readyQueue.poll();

                            while (doctorQueue.peek().doctorState.get().equals(DoctorState.NotAvailable)) {
                                doctorQueue.poll();
                            }
                            if (doctorQueue.peek().nextAvailableTime > now) {
                                readyQueue.add(selectedPatient);
                                lock.wait(doctorQueue.peek().nextAvailableTime - now);
                                break;
                            }
                            doctor = doctorQueue.poll();
                            selectedPatient.state.set(PatientState.prcoess);
                            doctor.nextAvailableTime = now + selectedPatient.duration;
                            doctorToPatient.put(doctor.id, selectedPatient.id);
                            doctorQueue.add(doctor);

                            if (doctorToPatient.containsKey(doctor.id)) {
                                Patient patient = patientsMap.get(doctorToPatient.get(doctor.id));
                                patient.state.set(PatientState.treated);
                                TreatmentRecord treatmentRecord = new TreatmentRecord(patient.id, doctor.id,
                                        patient.arrivalTIme, now, patient.duration, "treated");
                                treatmentRecords.computeIfAbsent(patient.id, k -> new ArrayList<>())
                                        .add(treatmentRecord);
                            }

                        } catch (InterruptedException e) {
                            isRunning = false;
                        } finally {

                        }
                    }
                }
            }
        }

        @Override
        public void close() throws IOException {
            synchronized (lock) {
                isRunning = false;
                schedulerThread.interrupt();
                releaseDoctorAndPatient();
            }
        }

        void releaseDoctorAndPatient() {
            synchronized (lock) {
                long now = System.currentTimeMillis();
                for (Map.Entry<Integer, Integer> entry : doctorToPatient.entrySet()) {
                    int docId = entry.getKey();
                    int patientId = entry.getValue();
                    if (doctors.containsKey(docId) && doctors.get(docId).nextAvailableTime < now) {
                        if (!patientsMap.containsKey(patientId))
                            continue;
                        Patient patient = patientsMap.get(patientId);
                        patient.state.set(PatientState.failed);
                        treatmentRecords.computeIfAbsent(patient.id, k -> new ArrayList<>())
                                .add(new TreatmentRecord(patientId, docId, patient.arrivalTIme, now, patient.duration,
                                        "failed"));

                    }

                }
            }
        }

    }

    class EmergencyService {

    }

}
