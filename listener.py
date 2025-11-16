"""
CONSUMIDOR DE MENSAJES - PATRÓN FANOUT (Broadcast)
==================================================

Este script implementa un consumidor que se suscribe a un Exchange de tipo 'fanout'
en RabbitMQ (CloudAMQP). En este patrón, el consumidor recibe TODOS los mensajes
publicados en el Exchange, independientemente de las claves de enrutamiento.

Características:
- Exchange tipo 'fanout': Recibe todos los mensajes broadcast
- Cola exclusiva y temporal (se elimina al cerrar el consumidor)
- Conexión segura mediante AMQPS
- Formato profesional con Rich
- Procesamiento en tiempo real

Uso:
    python listener.py

Autor: Sistema IoT - Maestría
Fecha: Noviembre 2025
"""

import pika
import sys
import ssl
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.live import Live
from rich import box
from datetime import datetime

# Inicializar consola Rich
console = Console()

# Configuración del sistema
CLOUDAMQP_URL = "amqps://uppmlhey:DRiu1ISkfyQQx_rsW7J_b432uDZTAeCe@possum.lmq.cloudamqp.com/uppmlhey"
EXCHANGE_NAME = 'noticias_fanout_cloud'

# Contador de mensajes recibidos
message_count = 0
messages_received = []

def callback(ch, method, properties, body):
    """
    Función de callback que se ejecuta al recibir un mensaje.
    
    Args:
        ch: Canal de RabbitMQ
        method: Método de entrega
        properties: Propiedades del mensaje
        body: Cuerpo del mensaje
    """
    global message_count, messages_received
    message_count += 1
    
    timestamp = datetime.now().strftime("%H:%M:%S")
    message_text = body.decode('utf-8')
    
    # Almacenar mensaje
    messages_received.append({
        'numero': message_count,
        'hora': timestamp,
        'mensaje': message_text
    })
    
    # Crear tabla de mensaje recibido
    msg_table = Table(title=f"Mensaje #{message_count} Recibido", box=box.ROUNDED, border_style="green")
    msg_table.add_column("Campo", style="cyan", no_wrap=True)
    msg_table.add_column("Valor", style="white")
    
    msg_table.add_row("Número", str(message_count))
    msg_table.add_row("Hora", timestamp)
    msg_table.add_row("Exchange", method.exchange)
    msg_table.add_row("Mensaje", message_text)
    msg_table.add_row("Tamaño", f"{len(message_text)} caracteres")
    
    console.print("\n")
    console.print(msg_table)

def main():
    """
    Función principal que ejecuta el consumidor de mensajes tipo fanout.
    """
    global message_count
    
    # Mostrar encabezado
    console.print(Panel.fit(
        "[bold cyan]CONSUMIDOR DE MENSAJES - PATRÓN FANOUT[/bold cyan]\n"
        "[yellow]Suscripción a Broadcasting con RabbitMQ/CloudAMQP[/yellow]",
        border_style="cyan",
        box=box.DOUBLE
    ))
    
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
    
    # Declarar el Exchange
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='fanout')
    console.print(f"[bold green]✓ Exchange '{EXCHANGE_NAME}' declarado (tipo: fanout)[/bold green]")
    
    # Declarar cola exclusiva y temporal (se borra al cerrar el Consumer)
    result = channel.queue_declare(queue='', exclusive=True)
    queue_name = result.method.queue
    
    # Enlazar la cola al Exchange
    channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)
    
    # Tabla de configuración
    config_table = Table(title="Configuración del Consumidor", box=box.ROUNDED)
    config_table.add_column("Parámetro", style="cyan", no_wrap=True)
    config_table.add_column("Valor", style="magenta")
    
    config_table.add_row("Exchange", EXCHANGE_NAME)
    config_table.add_row("Tipo", "fanout (broadcast)")
    config_table.add_row("Cola", queue_name)
    config_table.add_row("Tipo de Cola", "Exclusiva y temporal")
    config_table.add_row("Auto-ACK", "Sí (automático)")
    config_table.add_row("Servidor", "CloudAMQP")
    config_table.add_row("Estado", "[bold green]Activo[/bold green]")
    
    console.print(config_table)
    console.print()
    
    # Panel de espera
    console.print(Panel(
        f"[bold white]Esperando mensajes en el Exchange '[cyan]{EXCHANGE_NAME}[/cyan]'...[/bold white]\n"
        f"[yellow]Cola asignada: {queue_name}[/yellow]\n\n"
        "[dim]Presiona CTRL+C para detener el consumidor[/dim]",
        title="[bold green]Escuchando[/bold green]",
        border_style="green"
    ))
    
    # Suscribirse con auto_ack=True (el mensaje se considera procesado al recibirlo)
    channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
    
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        console.print("\n")
        
        # Mostrar resumen final
        summary_table = Table(title="Resumen de Sesión", box=box.DOUBLE, border_style="cyan")
        summary_table.add_column("Métrica", style="cyan", no_wrap=True)
        summary_table.add_column("Valor", style="white", justify="right")
        
        summary_table.add_row("Total de mensajes recibidos", str(message_count))
        summary_table.add_row("Exchange utilizado", EXCHANGE_NAME)
        summary_table.add_row("Cola temporal", queue_name)
        
        console.print(summary_table)
        
        console.print("\n[bold yellow]Interrupción recibida. Cerrando conexión...[/bold yellow]")
        connection.close()
        console.print("[bold green]✓ Conexión cerrada correctamente[/bold green]")
        
        console.print(Panel(
            "[bold white]El consumidor se ha detenido y la cola temporal ha sido eliminada.[/bold white]",
            title="[bold cyan]Finalizado[/bold cyan]",
            border_style="cyan"
        ))

if __name__ == "__main__":
    main()