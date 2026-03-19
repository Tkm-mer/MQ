#include "mq_connection.hpp"
#include "mq_worker.hpp"
#include <chrono>
#include <google/protobuf/map.h>
#include <memory>
#include <string>
#include <thread>

void cb(mq::Channel::ptr& channel, const std::string consumer_tag, const mq::BaicAttribute* bq, const std::string& body) {
    DLOG("%s消费了消息: %s", consumer_tag.c_str(), body.c_str());
    channel->basicAck(bq->id());
}
int main(int argc, char* argv[]) {
    if(argc != 2) {
        DLOG("usage: ./consume_client queuename");
        return 1;
    }
    // 实例化了一个异步工作线程对象
    mq::AsyncWorker::ptr awp = std::make_shared<mq::AsyncWorker>();
    // 实例化了一个连接对象
    mq::Connection::ptr conn = std::make_shared<mq::Connection>("127.0.0.1", 8085, awp);
    // 通过连接创建了一个信道
    mq::Channel::ptr channel = conn->openChannel();
    // 声明一个交换机,并设置对应的模式
    google::protobuf::Map<std::string, std::string> temp;
    channel->declareExchange("exchange1", mq::ExchangeType::TOPIC, true, false, temp);
    // 声明了一个队列
    channel->declareQueue("queue1", true, false, false, temp);
    // 声明了另一个队列
    channel->declareQueue("queue2", true, false, false, temp);
    // 绑定第一个队列到交换机,并设置binding_key为queue1
    channel->queueBind("exchange1", "queue1", "queue1");
    // 绑定第二个队列到交换机, 并设置binding_key为news.music.#
    channel->queueBind("exchange1", "queue2", "news.music.#");
    
    auto functor = std::bind(cb, channel, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
    channel->basicConsume("consumer1", argv[1], false, functor);

    while(1) std::this_thread::sleep_for(std::chrono::seconds(3));
    conn->closeChannel(channel);
    return 0;
}