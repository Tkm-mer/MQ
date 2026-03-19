#include "mq_connection.hpp"
#include <string>

int main() {
    // 实例化了一个异步工作线程对象
    mq::AsyncWorker::ptr awp = std::make_shared<mq::AsyncWorker>();
    // 实例化了一个连接对象
    mq::Connection::ptr conn = std::make_shared<mq::Connection>("127.0.0.1", 8085, awp);
    // 通过连接创建了一个信道
    mq::Channel::ptr channel = conn->openChannel();
    // 声明一个交换机,并设置对应的模式
    google::protobuf::Map<std::string, std::string> temp;
    channel->declareExchange("exchange1", mq::ExchangeType::TOPIC,true, false, temp);
    // 声明了一个队列
    channel->declareQueue("queue1", true, false, false, temp);
    // 声明了另一个队列
    channel->declareQueue("queue2", true, false, false, temp);
    // 绑定第一个队列到交换机,并设置binding_key为queue1
    channel->queueBind("exchange1", "queue1", "queue1");
    // 绑定第二个队列到交换机, 并设置binding_key为news.music.#
    channel->queueBind("exchange1", "queue2", "news.music.#");
    
    // 循环地向交换机里面发布消息
    for(int i = 0; i < 10; i++) {
        mq::BaicAttribute ba;
        ba.set_id(mq::UUIDHelper::uuid());
        ba.set_delivery_mode(mq::DeliveryMode::DURABLE);
        ba.set_routing_key("news.music.pop"); //news.music.pop /  queue1
        channel->basicPublish("exchange1", &ba, "hello world-" + std::to_string(i));
    }

    mq::BaicAttribute ba;
    ba.set_id(mq::UUIDHelper::uuid());
    ba.set_delivery_mode(mq::DeliveryMode::DURABLE);
    ba.set_routing_key("news.music.soprt");
    channel->basicPublish("exchange1", &ba, "hello bite");

    ba.set_routing_key("news.soprt");
    channel->basicPublish("exchange1", &ba, "hello xywl");

    conn->closeChannel(channel);
    return 0;
}
