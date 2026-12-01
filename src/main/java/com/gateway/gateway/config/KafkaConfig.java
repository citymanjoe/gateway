package com.gateway.gateway.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

@Configuration
public class KafkaConfig {

    private final int topicReplicas;

    public KafkaConfig(@Value("${gateway.kafka.topic-replicas:3}") int topicReplicas) {
        this.topicReplicas = topicReplicas;
    }

    public static final String TOPIC_SMS_TX_MTN     = "sms.tx.mtn";
    public static final String TOPIC_SMS_TX_GLO     = "sms.tx.glo";
    public static final String TOPIC_SMS_TX_AIRTEL  = "sms.tx.airtel";
    public static final String TOPIC_SMS_TX_9MOBILE = "sms.tx.9mobile";
    public static final String TOPIC_SMS_PROMO      = "sms.promo.bulk";
    public static final String TOPIC_EMAIL_TX       = "email.tx.high";
    public static final String TOPIC_EMAIL_PROMO    = "email.promo.bulk";
    public static final String TOPIC_DLR_EVENTS     = "gateway.dlr.events";
    public static final String TOPIC_RETRY_DLQ      = "gateway.retry.dlq";

    @Bean public NewTopic smsTxMtnTopic()     { return TopicBuilder.name(TOPIC_SMS_TX_MTN).partitions(32).replicas(topicReplicas).build(); }
    @Bean public NewTopic smsTxGloTopic()     { return TopicBuilder.name(TOPIC_SMS_TX_GLO).partitions(24).replicas(topicReplicas).build(); }
    @Bean public NewTopic smsTxAirtelTopic()  { return TopicBuilder.name(TOPIC_SMS_TX_AIRTEL).partitions(32).replicas(topicReplicas).build(); }
    @Bean public NewTopic smsTx9mobileTopic() { return TopicBuilder.name(TOPIC_SMS_TX_9MOBILE).partitions(24).replicas(topicReplicas).build(); }
    @Bean public NewTopic smsPromoTopic()     { return TopicBuilder.name(TOPIC_SMS_PROMO).partitions(64).replicas(topicReplicas).build(); }
    @Bean public NewTopic emailTxTopic()      { return TopicBuilder.name(TOPIC_EMAIL_TX).partitions(32).replicas(topicReplicas).build(); }
    @Bean public NewTopic emailPromoTopic()   { return TopicBuilder.name(TOPIC_EMAIL_PROMO).partitions(64).replicas(topicReplicas).build(); }
    @Bean public NewTopic dlrEventsTopic()    { return TopicBuilder.name(TOPIC_DLR_EVENTS).partitions(64).replicas(topicReplicas).build(); }
    @Bean public NewTopic retryDlqTopic()     { return TopicBuilder.name(TOPIC_RETRY_DLQ).partitions(16).replicas(topicReplicas).build(); }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> batchKafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(true);
        factory.setConcurrency(8);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
