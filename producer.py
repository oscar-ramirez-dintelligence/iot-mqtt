"""
PRODUCTOR DE MENSAJES - PATRÓN FANOUT (Broadcast)
=================================================

Este script implementa un productor que envía mensajes a un Exchange de tipo 'fanout'
en RabbitMQ (CloudAMQP). En este patrón, el mensaje se envía a TODOS los consumidores
suscritos, sin importar las claves de enrutamiento.

Características:
- Exchange tipo 'fanout': Broadcasting a todos los suscriptores
- Conexión segura mediante AMQPS
- Manejo robusto de errores
- Formato profesional con Rich

Uso:
    python producer.py

Autor: Sistema IoT - Maestría
Fecha: Noviembre 2025
"""

import pika
import sys
import ssl
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich import box
from datetime import datetime

# Inicializar consola Rich
console = Console()

# Configuración del sistema
CLOUDAMQP_URL = "amqps://uppmlhey:DRiu1ISkfyQQx_rsW7J_b432uDZTAeCe@possum.lmq.cloudamqp.com/uppmlhey"
EXCHANGE_NAME = 'noticias_fanout_cloud'

def main():
    """
    Función principal que ejecuta el productor de mensajes tipo fanout.
    """
    # Mostrar encabezado
    console.print(Panel.fit(
        "[bold cyan]PRODUCTOR DE MENSAJES - PATRÓN FANOUT[/bold cyan]\n"
        "[yellow]Sistema de Broadcasting con RabbitMQ/CloudAMQP[/yellow]",
        border_style="cyan",
        box=box.DOUBLE
    ))
    
    # Tabla de configuración
    config_table = Table(title="Configuración del Sistema", box=box.ROUNDED)
    config_table.add_column("Parámetro", style="cyan", no_wrap=True)
    config_table.add_column("Valor", style="magenta")
    
    config_table.add_row("Exchange", EXCHANGE_NAME)
    config_table.add_row("Tipo", "fanout (broadcast)")
    config_table.add_row("Servidor", "CloudAMQP (possum.lmq.cloudamqp.com)")
    config_table.add_row("Protocolo", "AMQPS (seguro)")
    config_table.add_row("Fecha/Hora", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    
    console.print(config_table)
    console.print()
    
    # Establecer conexión
    console.print("[bold yellow]Estableciendo conexión con CloudAMQP...[/bold yellow]")
    
    # Configurar SSL context para evitar problemas de certificado
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLSv1_2)
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    params = pika.URLParameters(CLOUDAMQP_URL)
    params.ssl_options = pika.SSLOptions(context=ssl_context)
    
    try:
        connection = pika.BlockingConnection(params)
        console.print("[bold green]✓ Conexión establecida exitosamente[/bold green]")
    except pika.exceptions.AMQPConnectionError as e:
        console.print(f"[bold red]✗ Error al conectar con CloudAMQP:[/bold red] {e}")
        sys.exit(1)
    
    channel = connection.channel()
    
    # Declarar el Exchange de tipo 'fanout'
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='fanout')
    console.print(f"[bold green]✓ Exchange '{EXCHANGE_NAME}' declarado (tipo: fanout)[/bold green]")
    console.print()
    
    # Mensaje a enviar
    message = "¡ALERTA GLOBAL! Esto llega a todos los suscriptores."
    
    # Publicar el mensaje al Exchange (routing_key se ignora en fanout)
    try:
        channel.basic_publish(
            exchange=EXCHANGE_NAME, 
            routing_key='',  # Se ignora en fanout
            body=message.encode('utf-8')
        )
        
        # Mostrar resultado
        result_table = Table(title="Mensaje Enviado", box=box.ROUNDED, border_style="green")
        result_table.add_column("Campo", style="cyan", no_wrap=True)
        result_table.add_column("Información", style="white")
        
        result_table.add_row("Exchange", EXCHANGE_NAME)
        result_table.add_row("Tipo de Distribución", "Broadcast (todos los suscriptores)")
        result_table.add_row("Mensaje", message)
        result_table.add_row("Codificación", "UTF-8")
        result_table.add_row("Estado", "[bold green]✓ Enviado exitosamente[/bold green]")
        
        console.print(result_table)
        
    except Exception as e:
        console.print(f"[bold red]✗ Error al enviar mensaje:[/bold red] {e}")
        sys.exit(1)
    
    # Cerrar conexión
    connection.close()
    console.print("\n[bold cyan]✓ Conexión cerrada correctamente[/bold cyan]")
    
    # Panel informativo final
    console.print(Panel(
        "[bold white]El mensaje ha sido enviado a TODOS los consumidores suscritos al Exchange.\n"
        "En el patrón fanout, cada suscriptor activo recibirá una copia del mensaje.[/bold white]",
        title="[bold green]Información[/bold green]",
        border_style="green"
    ))

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Proceso interrumpido por el usuario[/bold yellow]")
        sys.exit(0)