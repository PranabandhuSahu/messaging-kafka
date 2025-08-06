package com.test.kafkaconsumer.config;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration
public class KafkaTopicConfig {
	@Bean
	public KafkaAdmin kafkaAdmin() {
		Map<String,Object> configs= new HashMap<>();
		configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "10.138.77.45:30093");
		return new KafkaAdmin(configs);
	}
}
