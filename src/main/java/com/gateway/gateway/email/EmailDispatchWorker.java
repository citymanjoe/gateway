package com.gateway.gateway.email;

import com.gateway.gateway.config.KafkaConfig;
import jakarta.annotation.PreDestroy;
import com.gateway.gateway.model.MessageEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
@Component
public class EmailDispatchWorker {

    private final EmailDispatchService emailDispatchService;
    private final ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public EmailDispatchWorker(EmailDispatchService emailDispatchService) {
        this.emailDispatchService = emailDispatchService;
    }

    @KafkaListener(
            topics = {KafkaConfig.TOPIC_EMAIL_TX, KafkaConfig.TOPIC_EMAIL_PROMO},
            groupId = "cg-email-workers",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consumeEmailBatch(List<MessageEvent> events, Acknowledgment ack) {
        List<CompletableFuture<Void>> futures = events.stream()
                .map(event -> CompletableFuture.runAsync(() -> emailDispatchService.send(event), virtualExecutor))
                .toList();

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        ack.acknowledge();
    }

    @PreDestroy
    public void shutdown() {
        virtualExecutor.shutdown();
    }
}
