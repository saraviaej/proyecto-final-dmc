from pyspark import pipelines as dp 
from pyspark.sql import functions as f

## 1. Creamos la tabla Gold clientes


@dp.table(
    name="gold.dim_cliente",
    comment="Dimensión Gold de clientes - Vista Materializada (SCD Tipo 1)"
)
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")

def create_dim_cliente():

    return spark.sql("""
        SELECT 
            customer_id,
            CONCAT(nombre, ' ', apellido) AS nombre_completo,
            email,
            ciudad,
            pais,
            segmento,
            fecha_registro,
            CURRENT_TIMESTAMP() AS _processed_at
        FROM 
            proyecto_final.silver.cliente
    """)


## 2. Creamos la tabla Gold productos
      

@dp.table(
    name="gold.dim_producto",
    comment="Dimensión Gold de productos - Vista Materializada (SCD Tipo 1)"
)
@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL")

def create_dim_producto():

    return spark.sql("""
        SELECT 
            product_id,
            nombre_producto,
            categoria,
            subcategoria,
            precio_unitario,
            proveedor,
            stock_actual,
            CURRENT_TIMESTAMP() AS _processed_at
        FROM 
            proyecto_final.silver.producto
    """)

## 3. Creamos la tabla dimension Fecha

@dp.table(
    
    name="gold.dim_fecha",
    comment="Dimensión Gold de Fechas (Calendario)"
)

def create_dim_fecha():

    return spark.sql("""
WITH rango_fechas AS (

            SELECT explode(sequence(
                to_date('2020-01-01'), 
                to_date('2030-12-31'), 
                interval 1 day
            )) AS fecha
        )
        SELECT 

            fecha AS date_key,
            YEAR(fecha) AS anio,
            MONTH(fecha) AS mes,
            DAY(fecha) AS dia,
            QUARTER(fecha) AS trimestre,
            DAYOFWEEK(fecha) AS dia_semana_numero,
            date_format(fecha, 'MMMM') AS mes_nombre,
            date_format(fecha, 'EEEE') AS dia_nombre,
            CASE WHEN DAYOFWEEK(fecha) IN (1, 7) THEN True ELSE False END AS es_fin_semana
        FROM 
            rango_fechas
    """)


## 4. Creamos la tabla fact ventas


@dp.table(
    name="gold.fact_ventas",
    comment="Tabla de hechos Gold de ventas - métricas coherentes y FKs válidas"
)

@dp.expect_or_drop("fk_cliente_presente", "customer_key IS NOT NULL")
@dp.expect_or_drop("fk_producto_presente", "product_key IS NOT NULL")
@dp.expect_or_drop("fk_fecha_presente", "date_key IS NOT NULL")

# --- Métricas coherentes 

@dp.expect_or_drop("cantidad_no_negativa", "cantidad >= 0")
@dp.expect_or_drop("monto_no_negativo", "monto_total >= 0")
@dp.expect_or_drop("precio_no_negativo", "precio_unitario >= 0")

def create_fact_ventas():
    return spark.sql("""
        SELECT
            p.customer_id  as customer_key,
            d.product_id as product_key,
            CAST(p.fecha_pedido AS DATE) AS date_key,
            d.cantidad,
            d.precio_unitario,
            (d.cantidad * d.precio_unitario) AS monto_total,
            CURRENT_TIMESTAMP() AS processedat
        FROM proyecto_final.silver.pedido p
        JOIN proyecto_final.silver.detalle_pedidos d
            ON p.order_id = d.order_id
    """) 