package com.test.kafkaconsumer;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.KafkaAdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

@Service
public class KafkaTopicService {

	private KafkaAdmin kafkaAdmin;
	private AdminClient kafkaAdminClient;
	@Autowired
	public KafkaTopicService(KafkaAdmin kafkaAdmin) {
		this.kafkaAdmin = kafkaAdmin;
		Properties properties = new Properties();
		properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "10.138.77.45:30093");
		kafkaAdminClient = AdminClient.create(properties);
	}
	public void createTopic(String name) {
		NewTopic newTopic = new NewTopic(name, 1, (short) 1);
		kafkaAdmin.initialize();
		kafkaAdmin.createOrModifyTopics(newTopic);
	}
	public boolean deleteTopic(String topicName) {
		// TODO Auto-generated method stub
		List<String> list = new ArrayList<>();
		if(isTopicExists(topicName)) {
			list.add(topicName);
			kafkaAdminClient.deleteTopics(list);
			return true;
		}
		return false;
	}
	public boolean isTopicExists(String topicName) {
		try {
			return  kafkaAdminClient.listTopics().names().get().contains(topicName);
		} catch (InterruptedException e) {
			// TODO Auto-generated catch block
			e.printStackTrace();
		} catch (ExecutionException e) {
			// TODO Auto-generated catch block
			e.printStackTrace();
		}
		return false;
	}
	public Set<String> topicList() throws InterruptedException, ExecutionException {
		return kafkaAdminClient.listTopics().names().get();
	}
}
