package org.apache.spark.sql

import org.apache.spark.sql.BebeFunctions.{assertNotNull, knownNotNull, knownNullable}
import org.apache.spark.sql.functions.{col, lit, struct, transform, transform_keys, transform_values, when}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructField, StructType}

object DataFrameExt {

  /**
   * Aligns the nullability of the columns in the original schema to match the target schema.
   * Target fields missing from the original schema are filled with typed nulls (non-nullable ones are rejected).
   * Null parent structs stay null; array/map value nullability follows `containsNull` / `valueContainsNull`.
   * Data types are not cast.
   */
  private def alignSchemaNullability(
      originalSchema: StructType,
      targetSchema: StructType,
      alignNotNullToNullable: Boolean
  ): Seq[Column] = {
    def alignField(source: Option[StructField], target: StructField, value: Column, path: String): Column = {
      val aligned = source match {
        case Some(sf)                => alignValue(value, sf.dataType, target.dataType, sf.nullable, target.nullable, path)
        case None if target.nullable => lit(null).cast(target.dataType)
        case None                    => throw new IllegalArgumentException(s"Non-nullable field `$path` is missing from the original schema")
      }
      aligned.as(target.name, target.metadata)
    }

    def alignValue(value: Column, source: DataType, target: DataType, sourceNullable: Boolean, targetNullable: Boolean, path: String): Column = {
      val aligned = (source, target) match {
        case (s: StructType, t: StructType) =>
          val children = t.map(tf => alignField(s.find(_.name == tf.name), tf, value.getField(tf.name), s"$path.${tf.name}"))
          val fields   = struct(children: _*)
          if (sourceNullable) when(value.isNotNull, fields) else fields
        case (ArrayType(se, sContainsNull), ArrayType(te, tContainsNull)) =>
          transform(value, e => alignValue(e, se, te, sContainsNull, tContainsNull, s"$path[]"))
        case (s: MapType, t: MapType) =>
          val keysAligned = alignMapKeys(value, s.keyType, t.keyType, path)
          alignMapValues(keysAligned, s, t, path)
        case _ => value
      }
      withNullability(aligned, sourceNullable, targetNullable)
    }

    // Keys are never null, so the map is only rebuilt when key types differ.
    def alignMapKeys(map: Column, source: DataType, target: DataType, path: String): Column =
      if (source == target) map
      else transform_keys(map, (k, _) => alignValue(k, source, target, sourceNullable = false, targetNullable = false, s"$path{key}"))

    def alignMapValues(map: Column, source: MapType, target: MapType, path: String): Column =
      transform_values(
        map,
        (_, v) => alignValue(v, source.valueType, target.valueType, source.valueContainsNull, target.valueContainsNull, s"$path{value}")
      )

    def withNullability(value: Column, sourceNullable: Boolean, targetNullable: Boolean): Column =
      (targetNullable, sourceNullable, alignNotNullToNullable) match {
        case (false, true, _)     => assertNotNull(value)
        case (true, false, true)  => knownNullable(value)
        case (true, false, false) => value
        case (false, false, _)    => knownNotNull(value)
        case (true, true, _)      => knownNullable(value)
      }

    targetSchema.map { tf =>
      val column = col(s"`${tf.name.replace("`", "``")}`")
      alignField(originalSchema.find(_.name == tf.name), tf, column, tf.name)
    }
  }

  implicit class DataFrameMethods(df: DataFrame) {

    /**
     * Converts the DataFrame to the specified target schema, aligning nullability if required.
     * This is similar to `df.to(targetSchema)` but allows for nullability alignment by asserting nullability
     * for each column where the original nullability does not match the target nullability.
     *
     * @param targetSchema           The target schema to convert to.
     * @param alignNotNullToNullable by default if original column is not nullable and target column is nullable, it will not make it nullable.
     *                               If set to true, it will align target Dataframe column to nullable.
     * @return A new DataFrame with the specified schema.
     */
    def toSchemaWithNullabilityAligned(targetSchema: StructType, alignNotNullToNullable: Boolean = false): DataFrame = {
      val columns = alignSchemaNullability(df.schema, targetSchema, alignNotNullToNullable)
      df.select(columns: _*)
    }
  }
}
