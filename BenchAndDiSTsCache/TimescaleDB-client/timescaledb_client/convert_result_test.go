package timescaledb_client

import (
	"database/sql"
	"fmt"
	_ "github.com/jackc/pgx/v4/stdlib"
	codec "github.com/timescale/tsbs/protobuf"
	"google.golang.org/protobuf/proto"
	"log"
	"testing"
)

func TestProtoToResponse(t *testing.T) {
	var conn, err = sql.Open(pgxDriver, "host=192.168.1.101 dbname=devops_small user=postgres   sslmode=disable port=5432 password=Dell@123")
	if err != nil {
		panic(err)
	}
	queryString := "SELECT time_bucket('15 minute', time) as bucket,hostname,avg(usage_system),avg(usage_idle) FROM cpu WHERE hostname IN ('host_1','host_2','host_3') AND time >= '2022-12-30 09:00:00 +0000' AND time < '2022-12-30 10:00:00 +0000' GROUP BY hostname,bucket ORDER BY hostname,bucket;"
	segment := "{(cpu.hostname=host_1)(cpu.hostname=host_2)(cpu.hostname=host_3)}#{usage_system[int64],usage_idle[int64]}#{empty}#{mean,15m}"
	partialSegment, _, metric := SplitPartialSegment(segment)
	starSegment := GetStarSegment(metric, partialSegment)
	rows, err := conn.Query(queryString)
	if err != nil {
		panic(err)
	}
	respData := RowsToInterface(rows, 4)
	semMeta := ResponseToProto(respData, []string{"int64", "string", "float64", "float64"}, []string{"hostname=host_1", "hostname=host_2", "hostname=host_3"}, metric, partialSegment, starSegment)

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
	values, _, _, _, _ := ProtoToResponse(&newMeta, []string{"int64", "string", "float64", "float64"})
	fmt.Println(values)
}
