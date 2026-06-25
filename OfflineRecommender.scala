import org.apache.spark.sql.SparkSession
import org.apache.spark.ml.recommendation.ALS
import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.hadoop.hbase.HBaseConfiguration
import org.apache.hadoop.hbase.TableName
import org.apache.hadoop.hbase.client._
import org.apache.hadoop.hbase.util.Bytes
import scala.collection.JavaConverters._

object OfflineRecommender {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("AdRecommendation")
      .master("local[*]")
      .getOrCreate()

    // 从 HDFS 读取 u.data（使用你上传的完整文件，Spark 会自动读取全部数据）
    val ratingDF = spark.read
      .option("delimiter", "\t")
      .option("inferSchema", "true")
      .csv("/user/hadoop/data/u.data")
      .toDF("userId", "adId", "rating", "timestamp")
      .filter("rating >= 2")   // 只保留正向反馈

    // 划分训练/测试集
    val Array(train, test) = ratingDF.randomSplit(Array(0.8, 0.2))

    // ALS 模型
    val als = new ALS()
      .setMaxIter(15)
      .setRank(10)
      .setRegParam(0.01)
      .setUserCol("userId")
      .setItemCol("adId")
      .setRatingCol("rating")
      .setColdStartStrategy("drop")

    val model = als.fit(train)

    // 评估 RMSE
    val predictions = model.transform(test)
    val evaluator = new RegressionEvaluator()
      .setMetricName("rmse")
      .setLabelCol("rating")
      .setPredictionCol("prediction")
    val rmse = evaluator.evaluate(predictions)
    println(s"RMSE = $rmse")

    // 为所有用户生成前10条推荐
    val userRecs = model.recommendForAllUsers(10)
    userRecs.show(20, truncate = false)

    // 写入 HBase ad_recommend 表
    val hbaseConf = HBaseConfiguration.create()
    val conn = ConnectionFactory.createConnection(hbaseConf)
    val table = conn.getTable(TableName.valueOf("ad_recommend"))

    val puts = userRecs.collect().flatMap { row =>
      val userId = row.get(0).toString
      val recStr = row.get(1).toString
      val put = new Put(Bytes.toBytes(userId))
      put.addColumn(Bytes.toBytes("rec"), Bytes.toBytes("ad_list"), Bytes.toBytes(recStr))
      put.addColumn(Bytes.toBytes("rec"), Bytes.toBytes("update_time"),
                    Bytes.toBytes(System.currentTimeMillis().toString))
      Some(put)
    }.toList

    if (puts.nonEmpty) table.put(puts.asJava)
    table.close()
    conn.close()

    spark.stop()
    println("推荐完成，结果已写入 HBase")
  }
}

