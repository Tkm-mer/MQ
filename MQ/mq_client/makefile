.PHONY: publish_client consume_client
all:publish_client consume_client
publish_client : mq_publish_client.cc ../mqcommon/mq_proto.pb.cc ../mqcommon/mq_msg.pb.cc ../third/include/muduo/proto/codec.cc
	g++ -g -std=c++11 $^ -o $@ -I../third/include -L../third/lib  -lmuduo_net -lmuduo_base -pthread -lprotobuf -lz
consume_client : mq_consume_client.cc ../mqcommon/mq_proto.pb.cc ../mqcommon/mq_msg.pb.cc ../third/include/muduo/proto/codec.cc
	g++ -g -std=c++11 $^ -o $@ -I../third/include -L../third/lib  -lmuduo_net -lmuduo_base -pthread -lprotobuf -lz