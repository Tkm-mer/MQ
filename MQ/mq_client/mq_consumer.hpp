#ifndef __MY_CONSUMER_H__
#define __MY_CONSUMER_H__
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <vector>
#include <functional>
namespace mq {
    using ConsumerCallBack = std::function<void(const std::string, const BaicAttribute* ba, const std::string)>;
    struct Consumer {
        using ptr = std::shared_ptr<Consumer>;
        std::string tag;
        std::string qname;
        bool auto_ack;
        ConsumerCallBack callback;
        Consumer() {
            DLOG("new consumer: %p", this);
        }
        Consumer(const std::string& _ctag, const std::string& _qname, bool _auto_ack, const ConsumerCallBack& cc)
        :tag(_ctag), qname(_qname), auto_ack(_auto_ack), callback(std::move(cc)) {
            DLOG("new consumer: %p", this);
        }
        ~Consumer() {
            DLOG("del consumer: %p", this);
        }
    };
}
#endif