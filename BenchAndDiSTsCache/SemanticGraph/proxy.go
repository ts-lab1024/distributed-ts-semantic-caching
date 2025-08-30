package SemanticGraph

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
)

var ProxyAddress string = "192.168.1.102:8080"

// var ProxyAddress string = ":11210"
var DBUrlList []string
var CacheUrlList []string

type StatInfo struct {
	SemanticSegment string `json:"SemanticSegment"`
	ByteLength      uint64 `json:"ByteLength"`
	WorkerNum       int    `json:"WorkerNum"`
}

type InstanceInfo struct {
	CacheUrl []string `json:"CacheUrl"`
	DBUrl    string   `json:"DBUrl"`
}

type BuildInfo struct {
	BuildGraphNum uint64 `json:"BuildGraphNum"`
	WorkerNum     int    `json:"WorkerNum"`
}

func InitProxy() {
	http.HandleFunc("/stat", proxyCollectStatHandler)
	http.HandleFunc("/buildgraph", proxyBuildGraphHandler)
	http.HandleFunc("/instance", proxyGetInstanceHandler)
	http.HandleFunc("/dbconn", proxyGetDBConnHandler)
	http.HandleFunc("/mpickserver", proxyMemcachePickServerHandler)
	http.HandleFunc("/mbuildmap", proxyMemcacheBuildMapHandler)

	SGraph = NewSemanticGraph()
	HisRecord = NewHistoryRecord()

	fmt.Printf("Starting proxy server on %s\n", ProxyAddress)
	err := http.ListenAndServe(ProxyAddress, nil)
	if err != nil {
		log.Fatal("Fail to start proxy server: ", err)
	}

}

func proxyCollectStatHandler(w http.ResponseWriter, r *http.Request) {
	var statinfo StatInfo
	err := json.NewDecoder(r.Body).Decode(&statinfo)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	RecordLock.Lock()
	HisRecord.Record[statinfo.SemanticSegment] += statinfo.ByteLength
	RecordLock.Unlock()

	w.WriteHeader(http.StatusOK)
}

func proxyBuildGraphHandler(w http.ResponseWriter, r *http.Request) {
	var buildInfo BuildInfo
	err := json.NewDecoder(r.Body).Decode(&buildInfo)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	QStat = HisRecord.StatStarSegment()
	SGraph = BuildSemanticGraph(QStat)
	nodeAvgvgLoad := QStat.AvgLoad()
	instanceAvgLoad := float64(nodeAvgvgLoad) * float64(SGraph.GetNodeNum()) / float64(len(CInstanceSlice))
	CopyNum(QStat, SGraph, instanceAvgLoad)
	SplitHighLoadNode(QStat, SGraph)
	nodes := TraverseSort(SGraph)
	for _, node := range nodes {
		SelectInstance(instanceAvgLoad, node, CInstanceSlice, QStat)
	}

	FinishBuildGraph = true

	fmt.Println("cache instance num:  ", len(CInstanceSlice))

	for j, c := range CInstanceSlice {
		fmt.Printf("%d : load : %f , node num : %d\n", j, CInstanceSlice[j].Load, len(CInstanceSlice[j].Nodes))
		tmpLoad := float64(0)
		fmt.Printf("*************** instance %d **********\n", j)
		for _, node := range c.Nodes {
			fmt.Println(node.GetHashCode(), QStat.StatInfo[node.GetHashCode()])
			tmpLoad += float64(QStat.StatInfo[node.GetHashCode()]) / float64(node.GetCopyNum())
		}
		//fmt.Printf("tmp load: %f, expected load: %f\n", tmpLoad, c.Load)
	}

	_, err = fmt.Fprintf(os.Stderr, "build semantic graph complete after %d queries with %d workers\n", buildInfo.BuildGraphNum, buildInfo.WorkerNum)
	_, err = fmt.Fprintf(os.Stderr, "node num: %d , edge num: %d , avg instance load: %f\n\n", SGraph.GetNodeNum(), SGraph.GetEdgeNum(), instanceAvgLoad)
	if err != nil {
		log.Fatal(err)
	}

	w.WriteHeader(http.StatusOK)
}

func proxyGetInstanceHandler(w http.ResponseWriter, r *http.Request) {
	var statinfo StatInfo
	err := json.NewDecoder(r.Body).Decode(&statinfo)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	_, star, _ := SplitSegment(statinfo.SemanticSegment)
	instanceID := SGraph.FindSemanticNode(star).InstanceID
	cacheList := make([]string, 0)
	for _, id := range instanceID {
		cacheList = append(cacheList, CacheUrlList[id])
	}
	instInfo := InstanceInfo{
		CacheUrl: cacheList,
		DBUrl:    DBUrlList[statinfo.WorkerNum%len(DBUrlList)],
	}

	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	json.NewEncoder(w).Encode(instInfo)
}

func proxyGetDBConnHandler(w http.ResponseWriter, r *http.Request) {
	var workerNum int
	err := json.NewDecoder(r.Body).Decode(&workerNum)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	json.NewEncoder(w).Encode(DBUrlList[workerNum%(len(DBUrlList))])
}

func proxyMemcachePickServerHandler(w http.ResponseWriter, r *http.Request) {
	var statinfo StatInfo
	err := json.NewDecoder(r.Body).Decode(&statinfo)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	instanceID := PickServer(statinfo.SemanticSegment)
	cacheList := make([]string, 0)
	cacheList = append(cacheList, CacheUrlList[instanceID])
	instInfo := InstanceInfo{
		CacheUrl: cacheList,
		DBUrl:    DBUrlList[statinfo.WorkerNum%len(DBUrlList)],
	}

	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	json.NewEncoder(w).Encode(instInfo)
}

func proxyMemcacheBuildMapHandler(w http.ResponseWriter, r *http.Request) {
	var buildInfo BuildInfo
	err := json.NewDecoder(r.Body).Decode(&buildInfo)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	BuildSelectorMap(HisRecord.Record)
	nodeAvgvgLoad := HisRecord.AvgLoad()
	instanceAvgLoad := nodeAvgvgLoad * float64(len(HisRecord.Record)) / float64(len(CInstanceSlice))
	posting := GetSelectorPostingList()

	FinishBuildGraph = true

	fmt.Println("cache instance num:  ", len(CInstanceSlice))

	for j := range CInstanceSlice {
		avgLoad := SelectorAvgLoad(posting[j])
		fmt.Printf("%d : load : %f , key num : %d\n", j, avgLoad*float64(len(posting[j])), len(posting[j]))
		fmt.Printf("*************** instance %d **********\n", j)
		//for k, v := range posting[j] {
		//	fmt.Println(k, v)
		//}
	}

	_, err = fmt.Fprintf(os.Stderr, "build memcache selector complete after %d queries with %d workers\n", buildInfo.BuildGraphNum, buildInfo.WorkerNum)
	_, err = fmt.Fprintf(os.Stderr, "segment key num: %d , avg instance load: %f\n\n", len(HisRecord.Record), instanceAvgLoad)
	if err != nil {
		log.Fatal(err)
	}
}
