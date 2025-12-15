package personal.rabbitmq_receiver_2026.listener;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;
import personal.rabbitmq_receiver_2026.dto.OrderDto;
import tools.jackson.databind.json.JsonMapper;
import com.rabbitmq.client.Channel;

@Service
@RequiredArgsConstructor
@Slf4j
public class ServiceListener {

    private final JsonMapper jsonMapper;
    private final RabbitTemplate rabbitTemplate;

    private int getRetryCount(Message message) {
        Object value = message.getMessageProperties()
                .getHeaders()
                .getOrDefault("x-retry-count", 0);
        return (int) value;
    }

    @RabbitListener(queues = "order.queue", containerFactory = "rabbitListenerContainerFactory")
    public void onMessage(OrderDto order, Channel channel, Message message) throws Exception {
        long tag = message.getMessageProperties().getDeliveryTag();

        try {
            log.info("Processing order {}, retry={}", order.getOrderId(), getRetryCount(message));
            channel.basicAck(tag, false);
        } catch (RuntimeException e) {
            handleRetryOrError(order, message, channel, tag);
        }
    }

    private void handleRetryOrError(OrderDto order, Message message, Channel channel, long tag) throws Exception {
        int retryCount = getRetryCount(message);

        if (retryCount < 3) {
            rabbitTemplate.convertAndSend(
                    "order.exchange",
                    "order.retry",
                    order,
                    msg -> {
                        msg.getMessageProperties().getHeaders()
                                .put("x-retry-count", retryCount + 1);
                        return msg;
                    }
            );
            channel.basicAck(tag, false);
        } else {
            rabbitTemplate.convertAndSend(
                    "order.exchange",
                    "order.error",
                    order,
                    msg -> {
                        msg.getMessageProperties().getHeaders().put("x-retry-count", retryCount);
                        msg.getMessageProperties().getHeaders().put("x-error-type", "order.error");
                        return msg;
                    }
            );

            channel.basicAck(tag, false);
        }
    }

}
