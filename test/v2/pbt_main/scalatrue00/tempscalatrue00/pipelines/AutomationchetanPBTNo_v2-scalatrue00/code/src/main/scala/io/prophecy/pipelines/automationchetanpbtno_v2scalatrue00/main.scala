package io.prophecy.pipelines.automationchetanpbtno_v2scalatrue00

import io.prophecy.libs._
import io.prophecy.pipelines.automationchetanpbtno_v2scalatrue00.config._
import io.prophecy.pipelines.automationchetanpbtno_v2scalatrue00.functions.UDFs._
import io.prophecy.pipelines.automationchetanpbtno_v2scalatrue00.functions.PipelineInitCode._
import io.prophecy.pipelines.automationchetanpbtno_v2scalatrue00.graph._
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions._
import java.time._

object Main {

  def apply(context: Context): Unit = {
    val df_s3_source_dataset = s3_source_dataset(context)
    lookup_table_builder(context, df_s3_source_dataset)
    val df_reformatted_customer_selects =
      reformatted_customer_selects(context, df_s3_source_dataset)
    val df_temporary_view_select_all =
      temporary_view_select_all(context, df_s3_source_dataset)
    val df_noop_script_execution =
      noop_script_execution(context, df_reformatted_customer_selects)
  }

  def main(args: Array[String]): Unit = {
    val config = ConfigurationFactoryImpl.getConfig(args)
    val spark: SparkSession = SparkSession
      .builder()
      .appName("AutomationchetanPBT_v2_scalatrue00")
      .enableHiveSupport()
      .getOrCreate()
    val context = Context(spark, config)
    spark.conf.set("prophecy.metadata.pipeline.uri",
                   "pipelines/AutomationchetanPBTNo_v2-scalatrue00"
    )
    spark.conf.set("spark.default.parallelism",             "4")
    spark.conf.set("spark.sql.legacy.allowUntypedScalaUDF", "true")
    registerUDFs(spark)
    MetricsCollector.instrument(spark,
                                "pipelines/AutomationchetanPBTNo_v2-scalatrue00"
    ) {
      apply(context)
    }
  }

}
