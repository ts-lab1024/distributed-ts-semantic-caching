package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	influxdb_client "github.com/timescale/tsbs/InfluxDB-client/v2"
	"github.com/timescale/tsbs/SemanticGraph"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/timescale/tsbs/pkg/query"
)

var bytesSlash = []byte("/")

type HTTPClient struct {
	client     *http.Client
	Host       []byte
	HostString string
	uri        []byte
}

type HTTPClientDoOptions struct {
	Debug                int
	PrettyPrintResponses bool
	chunkSize            uint64
	database             string
}

var httpClientOnce = sync.Once{}
var httpClient *http.Client

func getHttpClient() *http.Client {
	httpClientOnce.Do(func() {
		tr := &http.Transport{
			MaxIdleConnsPerHost: 1024,
		}
		httpClient = &http.Client{Transport: tr}
	})
	return httpClient
}

func NewHTTPClient(host string) *HTTPClient {
	return &HTTPClient{
		client:     getHttpClient(),
		Host:       []byte(host),
		HostString: host,
		uri:        []byte{},
	}
}

var cnt atomic.Uint64

func (w *HTTPClient) Do(q *query.HTTP, opts *HTTPClientDoOptions, workerNum int) (float64, uint64, uint8, error) {
	w.uri = w.uri[:0]
	w.uri = append(w.uri, w.Host...)
	w.uri = append(w.uri, q.Path...)
	w.uri = append(w.uri, []byte("&db="+url.QueryEscape(opts.database))...)
	if opts.chunkSize > 0 {
		s := fmt.Sprintf("&chunked=true&chunk_size=%d", opts.chunkSize)
		w.uri = append(w.uri, []byte(s)...)
	}

	lag := float64(0)
	byteLength := uint64(0)
	hitKind := uint8(0)
	err := error(nil)

	var resp *influxdb_client.Response

	sss := strings.Split(string(q.RawQuery), ";")
	queryString := sss[0]
	segment := ""
	if len(sss) == 2 {
		segment = sss[1]
	}
	segment += ""

	//if cnt.Load() < SemanticGraph.BuildGraphNum {
	//	//SemanticGraph.HisRecord.StatInflux(queryString, segment, influxdb_client.DB, DBConn[workerNum%len(DBConn)])
	//
	//	qry := influxdb_client.NewQuery(queryString, influxdb_client.DB, "s")
	//	resp, err := DBConn[workerNum%len(DBConn)].Query(qry)
	//	if err != nil {
	//		panic(err)
	//	}
	//	totalRowLength := uint64(0)
	//	for _, result := range resp.Results {
	//		for _, series := range result.Series {
	//			totalRowLength += uint64(len(series.Values))
	//		}
	//	}
	//	colNum := SemanticGraph.ColumnNum(segment)
	//	SemanticGraph.RecordLock.Lock()
	//	SemanticGraph.HisRecord.Record[segment] += totalRowLength * uint64(colNum)
	//	SemanticGraph.RecordLock.Unlock()
	//
	//	cnt.Add(1)
	//	return 0, 0, 0, err
	//}
	//
	for !SemanticGraph.FinishBuildGraph {
		time.Sleep(5)
	}

	start := time.Now()
	if strings.EqualFold(strings.ToLower(influxdb_client.UseCache), "stscache") {
		if strings.EqualFold(SemanticGraph.DistAlgo, SemanticGraph.SemanticGraphAlgo) {
			statInfo := SemanticGraph.StatInfo{
				SemanticSegment: segment,
				ByteLength:      0,
				WorkerNum:       workerNum,
			}
			jsst, err := json.Marshal(statInfo)
			if err != nil {
				panic(err)
			}
			r, err := http.Post("http://"+SemanticGraph.ProxyAddress+"/instance", "application/json", bytes.NewBuffer(jsst))
			if err != nil {
				fmt.Println("post err: ", err)
			}
			defer r.Body.Close()
			var instInfo SemanticGraph.InstanceInfo
			json.NewDecoder(r.Body).Decode(&instInfo)

			_, byteLength, hitKind = influxdb_client.STsCacheClientSegDistributedProxy(instInfo.CacheUrl, instInfo.DBUrl, queryString, segment)

			//_, star, _ := SemanticGraph.SplitSegment(segment)
			//instanceID := SemanticGraph.SGraph.FindSemanticNode(star).InstanceID
			//
			//if len(instanceID) == 0 {
			//	node := SemanticGraph.SGraph.FindSemanticNode(star)
			//	fmt.Println(node.InstanceID)
			//}
			//_, byteLength, hitKind = influxdb_client.STsCacheClientSegDistributed(instanceID, DBConn[workerNum%len(DBConn)], queryString, segment)

		} else if strings.EqualFold(SemanticGraph.DistAlgo, SemanticGraph.MemcacheSelectorAlgo) {
			statInfo := SemanticGraph.StatInfo{
				SemanticSegment: segment,
				ByteLength:      0,
				WorkerNum:       workerNum,
			}
			jsst, err := json.Marshal(statInfo)
			if err != nil {
				panic(err)
			}
			r, err := http.Post("http://"+SemanticGraph.ProxyAddress+"/mpickserver", "application/json", bytes.NewBuffer(jsst))
			if err != nil {
				fmt.Println("post err: ", err)
			}
			defer r.Body.Close()
			var instInfo SemanticGraph.InstanceInfo
			json.NewDecoder(r.Body).Decode(&instInfo)

			_, byteLength, hitKind = influxdb_client.STsCacheClientSegDistributedProxy(instInfo.CacheUrl, instInfo.DBUrl, queryString, segment)

			//instanceID := SemanticGraph.PickServer(segment)
			//_, byteLength, hitKind = influxdb_client.STsCacheClientSegDistributed([]uint32{uint32(instanceID)}, DBConn[workerNum%len(DBConn)], queryString, segment)
		}

		//if len(sss) == 1 {
		//	_, byteLength, hitKind = influxdb_client.STsCacheClient(DBConn[workerNum%len(DBConn)], queryString)
		//} else {
		//	_, byteLength, hitKind = influxdb_client.STsCacheClientSeg(DBConn[workerNum%len(DBConn)], queryString, segment)

	} else {
		qry := influxdb_client.NewQuery(queryString, influxdb_client.DB, "s")
		resp, err = DBConn[workerNum%len(DBConn)].Query(qry)
		if err != nil {
			panic(err)
		}
		for _, result := range resp.Results {
			for _, series := range result.Series {
				totalRowLength += int64(len(series.Values))
			}
		}

	}

	lag = float64(time.Since(start).Nanoseconds()) / 1e6

	rowNum := 0
	if opts.PrettyPrintResponses {
		for _, result := range resp.Results {
			for _, series := range result.Series {
				rowNum += len(series.Values)
			}
		}
		fmt.Println("data row number: ", rowNum)
	}

	return lag, byteLength, hitKind, err
}

func (w *HTTPClient) Do2(q *query.HTTP, opts *HTTPClientDoOptions, workerNum int) (float64, uint64, uint8, error) {
	w.uri = w.uri[:0]
	w.uri = append(w.uri, w.Host...)
	w.uri = append(w.uri, q.Path...)
	w.uri = append(w.uri, []byte("&db="+url.QueryEscape(opts.database))...)
	if opts.chunkSize > 0 {
		s := fmt.Sprintf("&chunked=true&chunk_size=%d", opts.chunkSize)
		w.uri = append(w.uri, []byte(s)...)
	}

	err := error(nil)

	var resp *influxdb_client.Response

	sss := strings.Split(string(q.RawQuery), ";")
	queryString := sss[0]
	segment := ""
	if len(sss) == 2 {
		segment = sss[1]
	}
	segment += ""

	qry := influxdb_client.NewQuery(queryString, influxdb_client.DB, "s")
	resp, err = DBConn[workerNum%len(DBConn)].Query(qry)
	if err != nil {
		panic(err)
	}
	totalRowLength := uint64(0)
	for _, result := range resp.Results {
		for _, series := range result.Series {
			totalRowLength += uint64(len(series.Values))
		}
	}
	colNum := SemanticGraph.ColumnNum(segment)

	statdata := SemanticGraph.StatInfo{
		SemanticSegment: segment,
		ByteLength:      totalRowLength * uint64(colNum),
		WorkerNum:       workerNum,
	}
	jsonStat, err := json.Marshal(statdata)
	if err != nil {
		fmt.Println("json statdata convert err: ", err)
		return 0, 0, 0, err
	}
	r, err := http.Post("http://"+SemanticGraph.ProxyAddress+"/stat", "application/json", bytes.NewBuffer(jsonStat))
	if err != nil {
		fmt.Println("stat post err: ", err)
		return 0, 0, 0, err
	}
	defer r.Body.Close()

	cnt.Add(1)
	return 0, 0, 0, err

}
