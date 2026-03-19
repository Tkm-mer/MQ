#ifndef __MY_MQ_EXCHANGE__
#define __MY_MQ_EXCHANGE__
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>

namespace mq {
    // 定义交换机类
    struct Exchange {
        using ptr = std::shared_ptr<Exchange>;
        // 交换机的名字
        std::string name;
        // 交换机的类型
        ExchangeType type;
        // 持久化的标志
        bool durable;
        // 是否自动删除
        bool auto_delete;
        // 其他的参数
        google::protobuf::Map<std::string, std::string> args;
        Exchange() {}
        Exchange(const std::string& _name, ExchangeType _type, bool _durable, bool _auto_delete, 
            const google::protobuf::Map<std::string, std::string>& _args) {
                name = _name;
                type = _type;
                durable = _durable;
                auto_delete = _auto_delete;
                args = _args;
        }
        void setArgs(const std::string& str) {
            std::vector<std::string> buffer;
            StrHelper::split(str, "&", buffer);
            for(auto& s : buffer) {
                size_t pos = s.find("=");
                std::string key = s.substr(0, pos);
                std::string val = s.substr(pos + 1);
                args[key] = val;
            }
        }
        std::string getArgs() {
            std::string ret = "";
            for(auto& s : args) {
                ret += s.first + "=" + s.second + "&";
            }
            return ret;
        }
    };
    // 定义交换机持久化数据类 -- 使用sqlite数据库
    using ExchangeMap = std::unordered_map<std::string, Exchange::ptr>;
    class ExchangeMapper {
        public:
            ExchangeMapper(const std::string& dbfile) : _sql_helper(dbfile){
                std::string path = FileHelper::findParentDirectory(dbfile);
                FileHelper::createDirectory(path);
                assert(_sql_helper.open());
                createTable();
            }
            void createTable() {
                #define CREATE_TABLE "create table if not exists exchange_table (\
                    name varchar(32) primary key, \
                    type int, \
                    durable int, \
                    auto_delete int, \
                    args varchar(256));"
                bool ret = _sql_helper.exec(CREATE_TABLE, nullptr, nullptr);
                if(ret == false) {
                    DLOG("创建交换机数据库的表失败!!");
                    abort(); // 直接退出，不会做什么清理的工作了，这样做会生成一个核心转储的文件，方便后续的调试代码
                }
            }
            void removeTable() {
                #define DROP_TABLE "drop table if exists exchange_table;"
                bool ret = _sql_helper.exec(DROP_TABLE, nullptr, nullptr);
                if(ret == false) {
                    DLOG("删除交换机数据库的表失败!!");
                    abort();
                }
            }
            bool insert(Exchange::ptr& e) {
                std::stringstream ss;
                ss << "insert into exchange_table values(";
                ss << "'" << e->name << "', ";
                ss << e->type << ", ";
                ss << e->durable << ", ";
                ss << e->auto_delete << ", ";
                ss << "'" << e->getArgs() << "');";
                return _sql_helper.exec(ss.str(), nullptr, nullptr);
            }
            void remove(const std::string& name) {
                std::stringstream ss;
                ss << "delete from exchange_table where name=";
                ss << "'" << name << "';";
                _sql_helper.exec(ss.str(), nullptr, nullptr);
            }
            ExchangeMap recovery() {
                ExchangeMap ret;
                std::string sql = "select name, type, durable, auto_delete, args from exchange_table;";
                _sql_helper.exec(sql.c_str(), selectCallback, &ret);
                return ret;
            }
        private:
            static int selectCallback(void *data, int numcol, char** argv, char** colNames) {
                ExchangeMap* ret = (ExchangeMap*) data;
                auto e = std::make_shared<Exchange>();
                e->name = argv[0];
                e->type = (mq::ExchangeType)std::stoi(argv[1]);
                e->durable = (bool)std::stoi(argv[2]);
                e->auto_delete = (bool)std::stoi(argv[3]);
                if(argv[4]) e->setArgs(argv[4]);
                ret->insert(std::make_pair(e->name, e));
                return 0;
            }
            SqliteHelper _sql_helper;
    };
    // 交换机数据内存管理--对外的接口实现
    class ExchangeManager {
        public:
            using ptr = std::shared_ptr<ExchangeManager>;
            ExchangeManager(const std::string& dbfile) : _mapper(dbfile) {
                _exchanges = _mapper.recovery();
            }
            // 声明交换机
            bool declareExchange(const std::string& _name, ExchangeType _type, bool durable, bool auto_delete, 
                const google::protobuf::Map<std::string, std::string>& args) {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _exchanges.find(_name);
                    if(it != _exchanges.end()) {
                        return true;
                    }
                    auto e = std::make_shared<Exchange>(_name, _type, durable, auto_delete, args);
                    if(durable == true) {
                        bool flag = _mapper.insert(e);
                        if(!flag) return false;
                    }
                    _exchanges.insert({_name, e});
                    return true;
                }
            // 删除交换机
            void deleteExchange(const std::string& _name) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _exchanges.find(_name);
                if(it == _exchanges.end()) {
                    return;
                }
                if(it->second->durable == true) {
                    _mapper.remove(_name);
                }
                _exchanges.erase(_name);
            }
            // 获取指定的交换机
            Exchange::ptr selectExchange(const std::string& _name) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _exchanges.find(_name);
                if(it == _exchanges.end()) {
                    return Exchange::ptr();
                }
                return it->second;
            }
            // 判断交换机是否存在
            bool exists(const std::string& _name) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _exchanges.find(_name);
                if(it == _exchanges.end()) {
                    return false;
                }
                return true;
            }
            // 获取交换机的数量
            size_t size() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _exchanges.size();
            }
            // 清除数据
            void clear() {
                std::unique_lock<std::mutex> lock(_mutex);
                _mapper.removeTable();
                _exchanges.clear();
            }

        private:
            std::mutex _mutex; // 锁
            ExchangeMapper _mapper; // 数据库相关
            ExchangeMap _exchanges; // hash表相关
    };

}
#endif