package influxdb_client

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestGetFieldKeys(t *testing.T) {
	// 连接数据库
	var c, _ = NewHTTPClient(HTTPConfig{
		Addr: "http://192.168.1.101:8086",
	})
	MyDB := "iot_small"

	fieldKeys := GetFieldKeys(c, MyDB)

	fmt.Println(fieldKeys)
	fmt.Println("measurement:")
	for key, val := range fieldKeys {
		fmt.Printf("%s\n", key)
		//fmt.Println("\tfield and datatype:")
		for k, v := range val {
			fmt.Printf("\t%s:%s\n", k, v)
		}
	}
	/* iot fields */
	//diagnostics
	//	fuel_state:float64
	//	load_capacity:float64
	//	nominal_fuel_consumption:float64
	//	status:int64
	//	current_load:float64
	//	fuel_capacity:float64
	//readings
	//	nominal_fuel_consumption:float64
	//	velocity:float64
	//	elevation:float64
	//	fuel_capacity:float64
	//	heading:float64
	//	latitude:float64
	//	longitude:float64
	//	fuel_consumption:float64
	//	grade:float64
	//	load_capacity:float64

	//readingsField := []string{"elevation", "fuel_capacity", "fuel_consumption", "grade", "heading", "latitude", "load_capacity", "longitude", "nominal_fuel_consumption", "velocity"}
	//diagnField := []string{"current_load", "fuel_capacity", "fuel_state", "load_capacity", "nominal_fuel_consumption", "status"}
	//slices.Sort(readingsField)
	//slices.Sort(diagnField)
	//fmt.Println(readingsField)
	//fmt.Println(diagnField)
}

func TestGetIoTTagKV(t *testing.T) {
	// 连接数据库
	var c, _ = NewHTTPClient(HTTPConfig{
		Addr: "http://192.168.1.101:8086",
	})
	MyDB := "iot_large"

	measurementTagMap := GetTagKV(c, MyDB)

	fmt.Println(measurementTagMap.Measurement)
	for name, tagmap := range measurementTagMap.Measurement {
		fmt.Println(name) // 表名
		for i := range tagmap {
			for tagkey, tagvalue := range tagmap[i].Tag {
				fmt.Println(tagkey, tagvalue.Values) // tag key value
			}
		}
	}
	/* iot tags */
	//diagnostics
	//	device_version [v2.0]
	//	driver [Rodney Seth]
	//	fleet [South]
	//	model [G-2000]
	//	name [truck_0 truck_1]
	//readings
	//	device_version [v2.0]
	//	driver [Rodney Seth]
	//	fleet [South]
	//	model [G-2000]
	//	name [truck_0 truck_1]

	//tags := []string{"device_version", "driver", "fleet", "model", "name"}
	//slices.Sort(tags)
	//fmt.Println(tags)
}

func TestIngestInfluxPrint(t *testing.T) {
	var c, _ = NewHTTPClient(HTTPConfig{
		Addr: "http://192.168.1.101:8086",
	})

	tags := []string{"\"name\"", "device_version", "driver", "fleet", "model"}
	readingsField := []string{"elevation", "fuel_capacity", "fuel_consumption", "grade", "heading", "latitude", "load_capacity", "longitude", "nominal_fuel_consumption", "velocity"}
	//diagnField := []string{"current_load", "fuel_capacity", "fuel_state", "load_capacity", "nominal_fuel_consumption", "status"}
	diagnField := []string{"current_load", "fuel_state", "status"}

	tsar := strings.Join(tags, ",")
	for i := 0; i < 5; i++ {
		for j := range readingsField {
			query := fmt.Sprintf(`select %s,%s from "readings" where "name"='truck_%d' limit 1`, readingsField[j], tsar, i)
			q := NewQuery(query, "iot_large", "")
			resp, _ := c.Query(q)
			//fmt.Println(resp.ToString())

			if ResponseIsEmpty(resp) {
				continue
			}

			field := resp.Results[0].Series[0].Columns[1]
			tags := ""
			for k := 2; k < len(resp.Results[0].Series[0].Columns); k++ {
				tags += fmt.Sprintf("\"%s\":\"%s\",", resp.Results[0].Series[0].Columns[k], resp.Results[0].Series[0].Values[0][k])
			}
			str := fmt.Sprintf("{\"__name__\":\"%s\",%s}\n", field, tags[:len(tags)-1])
			fmt.Println(str)
		}
		for j := range diagnField {
			query := fmt.Sprintf(`select %s,%s from "diagnostics" where "name"='truck_%d' limit 1`, diagnField[j], tsar, i)
			q := NewQuery(query, "iot_large", "")
			resp, _ := c.Query(q)
			//fmt.Println(resp.ToString())

			if ResponseIsEmpty(resp) {
				continue
			}

			field := resp.Results[0].Series[0].Columns[1]
			tags := ""
			for k := 2; k < len(resp.Results[0].Series[0].Columns); k++ {
				tags += fmt.Sprintf("\"%s\":\"%s\",", resp.Results[0].Series[0].Columns[k], resp.Results[0].Series[0].Values[0][k])
			}
			str := fmt.Sprintf("{\"__name__\":\"%s\",%s}", field, tags[:len(tags)-1])
			fmt.Println(str)
		}
	}
}

func TestIngestInflux(t *testing.T) {
	var c, _ = NewHTTPClient(HTTPConfig{
		Addr: "http://192.168.1.101:8086",
	})

	file, err := os.Create("/home/dell/go/src/github.com/jasonK1024/TempusStore/global_index/testdata/iot_1k_series.json")
	if err != nil {
		// 处理错误
		panic(err)
	}
	defer file.Close()

	tags := []string{"\"name\"", "device_version", "driver", "fleet", "model"}
	readingsField := []string{"elevation", "fuel_capacity", "fuel_consumption", "grade", "heading", "latitude", "load_capacity", "longitude", "nominal_fuel_consumption", "velocity"}
	//diagnField := []string{"current_load", "fuel_capacity", "fuel_state", "load_capacity", "nominal_fuel_consumption", "status"}
	diagnField := []string{"current_load", "fuel_state", "status"}

	tsar := strings.Join(tags, ",")
	for i := 0; i < 1000; i++ {
		for j := range readingsField {
			query := fmt.Sprintf(`select %s,%s from "readings" where "name"='truck_%d' limit 1`, readingsField[j], tsar, i)
			q := NewQuery(query, "iot_large", "")
			resp, _ := c.Query(q)
			//fmt.Println(resp.ToString())

			if ResponseIsEmpty(resp) {
				continue
			}

			field := resp.Results[0].Series[0].Columns[1]
			tags := ""
			for k := 2; k < len(resp.Results[0].Series[0].Columns); k++ {
				tags += fmt.Sprintf("\"%s\":\"%s\",", resp.Results[0].Series[0].Columns[k], resp.Results[0].Series[0].Values[0][k])
			}
			str := fmt.Sprintf("{\"__name__\":\"%s\",%s}\n", field, tags[:len(tags)-1])
			//fmt.Println(str)

			// 将字符串写入文件
			_, err = file.WriteString(str)
			if err != nil {
				// 处理错误
				panic(err)
			}

			// 确保将数据写入到文件中
			err = file.Sync()
			if err != nil {
				panic(err)
			}

		}
		for j := range diagnField {
			query := fmt.Sprintf(`select %s,%s from "diagnostics" where "name"='truck_%d' limit 1`, diagnField[j], tsar, i)
			q := NewQuery(query, "iot_large", "")
			resp, _ := c.Query(q)
			//fmt.Println(resp.ToString())

			if ResponseIsEmpty(resp) {
				continue
			}

			field := resp.Results[0].Series[0].Columns[1]
			tags := ""
			for k := 2; k < len(resp.Results[0].Series[0].Columns); k++ {
				tags += fmt.Sprintf("\"%s\":\"%s\",", resp.Results[0].Series[0].Columns[k], resp.Results[0].Series[0].Values[0][k])
			}
			str := fmt.Sprintf("{\"__name__\":\"%s\",%s}\n", field, tags[:len(tags)-1])
			//fmt.Println(str)

			// 将字符串写入文件
			_, err = file.WriteString(str)
			if err != nil {
				// 处理错误
				panic(err)
			}

			// 确保将数据写入到文件中
			err = file.Sync()
			if err != nil {
				panic(err)
			}
		}
	}
}
