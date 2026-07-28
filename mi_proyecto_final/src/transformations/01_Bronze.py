from pyspark import pipelines as dp 
from pyspark.sql import functions as f

tablas_config = [
    {
        "nombre_tabla": "clientes",
        "formato": "csv",
        "source_path": "/Volumes/proyecto_final/landing/raw_data/clientes/"
    },
    {
        "nombre_tabla": "pedidos", 
        "formato": "json",
        "source_path": "/Volumes/proyecto_final/landing/raw_data/pedidos/"
    },
    {
        "nombre_tabla": "detalle_pedidos", 
        "formato": "json",
        "source_path": "/Volumes/proyecto_final/landing/raw_data/detalle_pedidos/"
    },
    {
        "nombre_tabla": "productos",  
        "formato": "csv",
        "source_path": "/Volumes/proyecto_final/landing/raw_data/productos/"
    }
]

def generar_tabla_bronze(config):

    nombre = config["nombre_tabla"]
    formato_archivo = config["formato"]
    ruta_origen = config["source_path"]
    
    @dp.table(
        name=f"proyecto_final.bronze.{nombre}_raw",
        comment=f"Ingesta cruda de {nombre} desde el volume en formato {formato_archivo}",
        table_properties={"quality": "bronze"}
    )
    def crear_tabla():
        reader = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", formato_archivo)
            .option("cloudFiles.inferColumnTypes", "true")
        )
        if formato_archivo == 'json':
            reader = reader.option("multiline", "true")

        return (
            reader.load(ruta_origen)
            .withColumn("_ingested_at", f.current_timestamp())
            .withColumn("_source_file", f.col("_metadata.file_path"))      
        )

for tabla in tablas_config:
    generar_tabla_bronze(tabla)