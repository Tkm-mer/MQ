#ifndef __MY_ROUTE_H__
#define __MY_ROUTE_H__
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
// #include <vector>

namespace mq{
    class Router {
        public: 
            static bool isLegalRoutingKey(const std::string& routing_key) {
                for(auto& s : routing_key) {
                    if((s >= 'a' && s <= 'z') || (s >= 'A' && s <= 'Z') || (s >= '0' && s <= '9') || s == '_' || s == '.') {
                        continue;
                    }
                    return false;
                }
                return true;
            }
            static bool isLegalBindingKey(const std::string& binding_key) {
                // 先验证单个字符的情况
                for(auto& s : binding_key) {
                    if((s >= 'a' && s <= 'z') || (s >= 'A' && s <= 'Z') || (s >= '0' && s <= '9') || s == '_' || s == '.' || s == '*' || s == '#') {
                        continue;
                    }
                    return false;
                }
                // 再验证是不是*和#单独存在
                std::vector<std::string> temp;
                StrHelper::split(binding_key, ".", temp);
                for(auto& s : temp) {
                    if((s.find("*") != std::string::npos || s.find("#") != std::string::npos) && s.size() > 1) {
                        return false;
                    }
                }
                // 最后验证*和#不能连续存在 
                for(int i = 1; i < temp.size(); i++) {
                    if(temp[i] == "#" && temp[i - 1] == "*") {
                        return false;
                    }else if(temp[i] == "#" && temp[i - 1] == "#") {
                        return false;
                    }else if(temp[i] == "*" && temp[i - 1] == "#") {
                        return false;
                    }else {
                        continue;
                    }
                }
                return true;
            }
            static bool route(ExchangeType type, const std::string& routing_key, const std::string& binding_key) {
                if(type == ExchangeType::DIRECT) {
                    return routing_key == binding_key;
                }else if(type == ExchangeType::FANOUT) {
                    return true;
                }else {
                    // 主题交换,实现的基本逻辑就是动态规划的思想下实现的
                    std::vector<std::string> rkey, bkey;
                    int n = StrHelper::split(routing_key, ".", rkey);
                    int m = StrHelper::split(binding_key, ".", bkey);
                    std::vector<std::vector<bool>> dp(m + 1, std::vector<bool>(n + 1, false));
                    // 如果binding_key是从"#"开始的，相当于是匹配到了空串
                    dp[0][0] = true;
                    for(int i = 1; i <= m; i++) {
                        if(bkey[i - 1] == "#") {
                            dp[i][0] = true;
                            continue;
                        }
                        break;
                    }
                    for(int i = 1; i <= m; i++) {
                        for(int j = 1; j <= n; j++) {
                            if(bkey[i - 1] == rkey[j - 1] || bkey[i - 1] == "*") {
                                dp[i][j] = dp[i - 1][j - 1];
                            }else if(bkey[i - 1] == "#"){
                                dp[i][j] = dp[i - 1][j - 1] || dp[i - 1][j] || dp[i][j - 1];
                            }
                        }
                    }
                    return dp[m][n];
                }
            }
    };
}
#endif