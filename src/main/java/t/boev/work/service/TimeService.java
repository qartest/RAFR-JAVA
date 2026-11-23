package t.boev.work.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import t.boev.work.config.RaftNetworkConfig;

import java.util.concurrent.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class TimeService {
    private final RaftNetworkConfig config;

    @Setter
    private Runnable heartbeatCallback = null;
    private final ScheduledExecutorService schedulerHeartbeat =
            Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> timeoutTaskHeartbeat;

    @Setter
    private Runnable electionCallback = null;
    private final ScheduledExecutorService schedulerElection =
            Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> timeoutTaskElection;

    public synchronized void resetHeartbeatTimer(){
        if(timeoutTaskHeartbeat != null){
            timeoutTaskHeartbeat.cancel(false);
        }

        long timeout = config.getRaftProperties().timing().heartbeatInterval().toMillis();
        timeoutTaskHeartbeat = schedulerHeartbeat.schedule(heartbeatCallback, timeout, TimeUnit.MILLISECONDS);
    }

    public synchronized void stopHeartbeatTimer(){
        if (timeoutTaskHeartbeat != null){
            timeoutTaskHeartbeat.cancel(false);
            timeoutTaskHeartbeat = null;
        }
    }

    public void shutdownHeartbeatTimer(){
        schedulerHeartbeat.shutdownNow();
    }

    public synchronized void resetElectionTimer(){
        if(timeoutTaskElection != null){
            timeoutTaskElection.cancel(false);
        }
        if(electionCallback == null){
            return;
        }
        long timeout = ThreadLocalRandom.current()
                .nextLong(config.getRaftProperties().timing().electionTimeoutMin().toMillis(),
                        config.getRaftProperties().timing().electionTimeoutMax().toMillis() + 1);
        timeoutTaskElection = schedulerElection.schedule(electionCallback, timeout, TimeUnit.MILLISECONDS);
    }

    public synchronized void stopElectionTimer(){
        if (timeoutTaskElection != null){
            timeoutTaskElection.cancel(false);
            timeoutTaskElection = null;
        }
    }

    public void shutdownElectionTimer(){
        schedulerElection.shutdownNow();
    }

    @PreDestroy
    public void destroy(){
        shutdownElectionTimer();
        shutdownHeartbeatTimer();
    }
}
