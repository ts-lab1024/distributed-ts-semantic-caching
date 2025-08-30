package influxdb_client

import (
	"fmt"
	codec "github.com/timescale/tsbs/protobuf"
	"google.golang.org/protobuf/proto"
	"log"
	"testing"
)

func TestProtoToResponse(t *testing.T) {
	var conn, _ = NewHTTPClient(HTTPConfig{
		Addr: "http://192.168.1.101:8086",
	})
	tableName := "devops_small"
	queryString := "SELECT mean(usage_system),mean(usage_idle),mean(usage_nice) FROM \"cpu\" WHERE (hostname = 'host_1' or hostname = 'host_2' or hostname = 'host_3') AND TIME >= '2022-10-30T09:00:00Z' AND TIME < '2022-10-30T10:00:00Z' GROUP BY \"hostname\",time(15m)"
	segment := "{(cpu.hostname=host_1)(cpu.hostname=host_2)(cpu.hostname=host_3)}#{usage_system[int64],usage_idle[int64],usage_nice[int64]}#{empty}#{mean,15m}"
	partialSegment, fields, metric := SplitPartialSegment(segment)
	starSegment := GetStarSegment(metric, partialSegment)
	fields = "time[int64]," + fields
	datatypes := GetDataTypeArrayFromSF(fields)

	qry := NewQuery(queryString, tableName, "s")
	resp, err := conn.Query(qry)
	if err != nil {
		panic(err)
	}
	numOfTable := GetNumOfTable(resp)
	semMeta := ResponseToProto(resp, datatypes, []string{"hostname=host_1", "hostname=host_2", "hostname=host_3"}, metric, partialSegment, starSegment, numOfTable)
	data, err := proto.Marshal(semMeta)
	if err != nil {
		log.Fatalf("Failed to marshal SemanticMeta: %v", err)
	}
	fmt.Printf("Serialized data: %v\n", data)

	// 反序列化
	var newMeta codec.SemanticMeta
	if err := proto.Unmarshal(data, &newMeta); err != nil {
		log.Fatalf("Failed to unmarshal SemanticMeta: %v", err)
	}
	fmt.Printf("Deserialized SemanticMeta: %+v\n", newMeta)
	newResp, _, _, _, _ := ProtoToResponse(&newMeta, datatypes)
	fmt.Println(newResp.ToString())
}
