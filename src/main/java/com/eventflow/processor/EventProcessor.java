package com.eventflow.processor;

import com.eventflow.repository.OrderDeliveryRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class EventProcessor {

    private final OrderDeliveryRepository orders;

    public EventProcessor(OrderDeliveryRepository orders) {
        this.orders = orders;
    }

    @Transactional
    public void process(String eventId) {
        // The guarded update serializes competing deliveries until this transaction commits.
        if (orders.claim(eventId)) {
            orders.complete(eventId);
        }
    }
}
