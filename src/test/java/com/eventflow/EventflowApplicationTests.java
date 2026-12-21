package com.eventflow;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "eventflow.messaging.enabled=false")
class EventflowApplicationTests {

	// Spring starts with messaging disabled.
	@Test
	void contextLoads() {
	}

}
