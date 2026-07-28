from pyspark import pipelines as dp 
from pyspark.sql import functions as f

## 1. Creamos la tabla silver clientes
    
@dp.table(
        name=f"proyecto_final.silver.cliente",
        comment=f"Limpieza de tabla cliente desde raw",
        table_properties={"quality": "silver"}
)
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect("valid_email","email rlike '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\\\.[a-zA-Z]{2,}$'")
@dp.expect_or_drop("valid_segmento","segmento in ('Retail', 'Premium')")



def create_silver_clientes_clean():

    return (
        spark.readStream.table("proyecto_final.bronze.clientes_raw")
        .select(
                "customer_id",
                "nombre",
                "apellido",
                "email",
                "ciudad",
                "pais",
                f.col("fecha_registro").cast("date").alias("fecha_registro"),
                "segmento",
                f.current_timestamp().alias("_ingested_at")
            )
        )
    
## 2. Creamos la tabla silver productos

@dp.table(
        name=f"proyecto_final.silver.producto",
        comment=f"Limpieza de tabla producto desde raw",
        table_properties={"quality": "silver"}
)
@dp.expect_or_fail("valid_product_id", "product_id IS NOT NULL")
@dp.expect_or_drop("valid_precio_unitario","precio_unitario > 0")
@dp.expect_or_drop("valid_stock_actual","stock_actual >= 0")


def create_silver_productos_clean():

    return (
        spark.readStream.table("proyecto_final.bronze.productos_raw")
        .select(
                "product_id",
                "nombre_producto",
                "categoria",
                "subcategoria",
                "precio_unitario",
                "proveedor",
                "stock_actual",
                f.current_timestamp().alias("_ingested_at")
            )
        )
    
## 3. Creamos la tabla silver pedidos

@dp.table(
        name=f"proyecto_final.silver.pedido",
        comment=f"Limpieza de tabla pedido desde raw",
        table_properties={"quality": "silver"}
)

@dp.expect("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_estado_pedido","estado_pedido IN ('completado', 'en_proceso', 'cancelado')")
@dp.expect_or_drop("valid_total_pedido","total_pedido >=0") 

def create_silver_pedidos_clean():

    return (
        spark.readStream.table("proyecto_final.bronze.pedidos_raw")
        .select(
                "order_id",
                "customer_id",
                f.col("fecha_pedido").cast("date").alias("fecha_pedido"),
                "canal_venta",
                "estado_pedido",
                "total_pedido",
                f.current_timestamp().alias("_ingested_at")
            )
        )

## 4. Creamos la tabla silver detalle de pedidos

@dp.table(
        name=f"proyecto_final.silver.detalle_pedidos",
        comment=f"Limpieza de tabla pedido desde raw",
        table_properties={"quality": "silver"}
)

@dp.expect_or_fail("valid_order_item_id", "order_item_id IS NOT NULL")
@dp.expect_or_fail("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_fail("valid_product_id", "product_id IS NOT NULL")
@dp.expect("valid_estado_cantidad","cantidad >0")

def create_silver_detalle_pedidos_clean():

    return (
        spark.readStream.table("proyecto_final.bronze.detalle_pedidos_raw")
        .select(
                "order_item_id",
                "order_id",
                "product_id",
                "cantidad",
                "precio_unitario",
                "descuento",
                f.current_timestamp().alias("_ingested_at")
            )
        )