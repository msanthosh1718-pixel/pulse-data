package org.example;

import io.siddhi.core.SiddhiAppRuntime;
import io.siddhi.core.SiddhiManager;
import io.siddhi.core.event.Event;
import io.siddhi.core.stream.input.InputHandler;
import io.siddhi.core.stream.output.StreamCallback;

public class CEP4HFPEngine {
    private SiddhiAppRuntime siddhiAppRuntime;
    private InputHandler hrHandler;

    private final int windowSize;     // Number of events in sliding window
    private final double hrDelta;     // Allowed deviation (± bpm)
    private final MongoDBAlertService alertService;

    public CEP4HFPEngine(int windowSize, double hrDelta, MongoDBAlertService alertService) {
        this.windowSize = windowSize;
        this.hrDelta = hrDelta;
        this.alertService = alertService;
    }

    public void initialize() {
        SiddhiManager siddhiManager = new SiddhiManager();

        String siddhiApp = ""
            + "define stream HeartRateStream (patientId string, timestamp long, hr double); "
            + "define stream LogStream (patientId string, timestamp long, hr double); "
            + "define stream BaselineStream (patientId string, hr double, baseline double, windowCount long, timestamp long); "
            + "define stream AlertStream (patientId string, hr double, baseline double, delta double, timestamp long); "

            // Raw input → LogStream
            + "@info(name='Tap') "
            + "from HeartRateStream "
            + "select patientId, timestamp, hr "
            + "insert into LogStream; "

            // Sliding window average
            + "@info(name='HR_SMA') "
            + "from HeartRateStream#window.length(" + windowSize + ") "
            + "select patientId, hr, avg(hr) as baseline, count() as windowCount, timestamp "
            + "insert into BaselineStream; "

            // Deviation alerts
            + "@info(name='HR_ALERT') "
            + "from BaselineStream "
            + "select patientId, hr, baseline, " + hrDelta + " as delta, timestamp "
            + "having (hr > baseline + " + hrDelta + " or hr < baseline - " + hrDelta + ") "
            + "insert into AlertStream; ";

        // Create Siddhi runtime
        siddhiAppRuntime = siddhiManager.createSiddhiAppRuntime(siddhiApp);

        // LogStream callback (raw data)
        siddhiAppRuntime.addCallback("LogStream", new StreamCallback() {
            @Override
            public void receive(Event[] events) {
                for (Event e : events) {
                    System.out.printf("[IN] patient=%s hr=%.2f ts=%d%n",
                            e.getData(0), e.getData(2), e.getData(1));
                }
            }
        });

        // Baseline stream callback
        siddhiAppRuntime.addCallback("BaselineStream", new StreamCallback() {
            @Override
            public void receive(Event[] events) {
                for (Event e : events) {
                    System.out.printf("[BASELINE] patient=%s hr=%.2f baseline=%.2f windowCount=%d ts=%d%n",
                            e.getData(0), e.getData(1), e.getData(2), e.getData(3), e.getData(4));
                }
            }
        });

        // Alert stream callback — store alerts in MongoDB
        siddhiAppRuntime.addCallback("AlertStream", new StreamCallback() {
            @Override
            public void receive(Event[] events) {
                for (Event e : events) {
                    String patientId = (String) e.getData(0);
                    double hr = (Double) e.getData(1);
                    double baseline = (Double) e.getData(2);
                    double delta = (Double) e.getData(3);
                    long ts = (Long) e.getData(4);

                    System.out.printf("[⚠️ ALERT] patient=%s hr=%.2f baseline=%.2f Δ=%.2f ts=%d%n",
                            patientId, hr, baseline, delta, ts);

                    // Save alert in MongoDB
                    alertService.saveAlert(patientId, "BPM", hr, baseline, "SiddhiDeviationRule", ts);
                }
            }
        });

        hrHandler = siddhiAppRuntime.getInputHandler("HeartRateStream");
        siddhiAppRuntime.start();
        System.out.println("✅ CEP4HFPEngine initialized (Siddhi-based sliding window BPM with alerts).");
    }

    public void processHeartRate(String patientId, long timestamp, double hr) throws InterruptedException {
        hrHandler.send(new Object[]{patientId, timestamp, hr});
    }

    public void shutdown() {
        if (siddhiAppRuntime != null) {
            siddhiAppRuntime.shutdown();
            System.out.println("🧩 Siddhi CEP Engine stopped.");
        }
    }
}
