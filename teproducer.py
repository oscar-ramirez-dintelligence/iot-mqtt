"""
PRODUCTOR DE MENSAJES - PATRÓN TOPIC (Enrutamiento por Temas)
==============================================================

Este script implementa un productor que envía mensajes a un Exchange de tipo 'topic'
en RabbitMQ (CloudAMQP). En este patrón, los mensajes se enrutan según patrones
de claves que permiten suscripciones flexibles y específicas.

Características:
- Exchange tipo 'topic': Enrutamiento basado en patrones
- Claves de enrutamiento jerárquicas (ej: area.gravedad)
- Conexión segura mediante AMQPS
- Formato profesional con Rich
- Argumentos de línea de comandos

Uso:
    python teproducer.py <clave.de.enrutamiento> <"Mensaje a enviar">
    
Ejemplos:
    python teproducer.py sistema.error "Error crítico en base de datos"
    python teproducer.py sensor.temperatura "Temperatura: 25°C"
    python teproducer.py app.info "Aplicación iniciada correctamente"

Patrones de claves:
    - area.gravedad (ej: sistema.error, sensor.warning, app.info)
    - Cada consumidor puede suscribirse a patrones específicos usando * y #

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
EXCHANGE_NAME = 'topic_logs_cloud'

def show_usage():
    """
    Muestra las instrucciones de uso del productor.
    """
    console.print(Panel.fit(
        "[bold red]Error: Argumentos insuficientes[/bold red]\n\n"
        "[bold cyan]Uso:[/bold cyan]\n"
        f"  python {sys.argv[0]} <clave.de.enrutamiento> <\"Mensaje a enviar\">\n\n"
        "[bold yellow]Ejemplos:[/bold yellow]\n"
        "  python teproducer.py sistema.error \"Error crítico en BD\"\n"
        "  python teproducer.py sensor.temperatura \"Temp: 25°C\"\n"
        "  python teproducer.py app.info \"App iniciada\"\n\n"
        "[bold white]Estructura de claves:[/bold white]\n"
        "  <área>.<gravedad> o <tipo>.<subtipo>\n"
        "  Ejemplos: sistema.error, sensor.warning, app.info",
        border_style="red",
        box=box.DOUBLE
    ))

def main():
    """
    Función principal que ejecuta el productor de mensajes tipo topic.
    """
    # Mostrar encabezado
    console.print(Panel.fit(
        "[bold cyan]PRODUCTOR DE MENSAJES - PATRÓN TOPIC[/bold cyan]\n"
        "[yellow]Sistema de Enrutamiento por Temas con RabbitMQ/CloudAMQP[/yellow]",
        border_style="cyan",
        box=box.DOUBLE
    ))
    
    # Validar argumentos
    if len(sys.argv) < 3:
        show_usage()
        sys.exit(1)
    
    routing_key = sys.argv[1]
    message = ' '.join(sys.argv[2:])
    
    # Validar formato de routing key (debe tener al menos un punto)
    if '.' not in routing_key:
        console.print(Panel(
            "[bold yellow]Advertencia:[/bold yellow]\n"
            f"La clave de enrutamiento '{routing_key}' no sigue el formato recomendado.\n"
            "Se recomienda usar el formato: <área>.<gravedad> (ej: sistema.error)",
            border_style="yellow"
        ))
    
    # Tabla de información del mensaje
    msg_table = Table(title="Información del Mensaje", box=box.ROUNDED)
    msg_table.add_column("Campo", style="cyan", no_wrap=True)
    msg_table.add_column("Valor", style="magenta")
    
    msg_table.add_row("Clave de Enrutamiento", routing_key)
    msg_table.add_row("Mensaje", message)
    msg_table.add_row("Longitud", f"{len(message)} caracteres")
    msg_table.add_row("Exchange", EXCHANGE_NAME)
    msg_table.add_row("Tipo de Exchange", "topic")
    msg_table.add_row("Fecha/Hora", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    
    console.print(msg_table)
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
    
    # Declarar un Exchange de tipo 'topic'
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='topic')
    console.print(f"[bold green]✓ Exchange '{EXCHANGE_NAME}' declarado (tipo: topic)[/bold green]")
    console.print()
    
    # Publicar el mensaje
    try:
        channel.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key=routing_key,
            body=message.encode('utf-8')
        )
        
        # Mostrar resultado
        result_table = Table(title="Mensaje Enviado Exitosamente", box=box.ROUNDED, border_style="green")
        result_table.add_column("Campo", style="cyan", no_wrap=True)
        result_table.add_column("Información", style="white")
        
        result_table.add_row("Exchange", EXCHANGE_NAME)
        result_table.add_row("Routing Key", routing_key)
        result_table.add_row("Mensaje", message)
        result_table.add_row("Codificación", "UTF-8")
        result_table.add_row("Estado", "[bold green]✓ Enviado[/bold green]")
        
        # Analizar la clave
        key_parts = routing_key.split('.')
        if len(key_parts) >= 2:
            result_table.add_row("Área/Tipo", key_parts[0])
            result_table.add_row("Gravedad/Subtipo", key_parts[1])
        
        console.print(result_table)
        
    except Exception as e:
        console.print(f"[bold red]✗ Error al enviar mensaje:[/bold red] {e}")
        sys.exit(1)
    
    # Cerrar conexión
    connection.close()
    console.print("\n[bold cyan]✓ Conexión cerrada correctamente[/bold cyan]")
    
    # Panel informativo final
    console.print(Panel(
        f"[bold white]El mensaje ha sido enviado con la clave '[cyan]{routing_key}[/cyan]'.[/bold white]\n\n"
        "Los consumidores suscritos a patrones que coincidan con esta clave recibirán el mensaje.\n\n"
        "[dim]Patrones que recibirán este mensaje:[/dim]\n"
        f"  • [yellow]{routing_key}[/yellow] (coincidencia exacta)\n"
        f"  • [yellow]{key_parts[0] if key_parts else '*'}.#[/yellow] (todos los mensajes del área)\n"
        f"  • [yellow]*.{key_parts[1] if len(key_parts) > 1 else '*'}[/yellow] (todos los mensajes de esta gravedad)\n"
        "  • [yellow]#[/yellow] (todos los mensajes)",
        title="[bold green]Información de Enrutamiento[/bold green]",
        border_style="green"
    ))

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Proceso interrumpido por el usuario[/bold yellow]")
        sys.exit(0)