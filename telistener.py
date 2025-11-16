"""
CONSUMIDOR DE MENSAJES - PATRÓN TOPIC (Enrutamiento por Temas)
===============================================================

Este script implementa un consumidor que se suscribe a mensajes específicos
de un Exchange de tipo 'topic' en RabbitMQ (CloudAMQP). Utiliza patrones de
suscripción flexibles para recibir solo los mensajes que le interesan.

Características:
- Exchange tipo 'topic': Suscripción basada en patrones
- Patrones de binding flexibles (* y #)
- Cola exclusiva y temporal
- Múltiples patrones de suscripción simultáneos
- Formato profesional con Rich

Uso:
    python telistener.py [patron_binding] [otro_patron] ...
    
Ejemplos:
    python telistener.py "sistema.*"           # Todos los mensajes de sistema
    python telistener.py "*.error"             # Todos los mensajes de error
    python telistener.py "sensor.#"            # Todos los mensajes de sensores
    python telistener.py "sistema.error" "app.error"  # Errores específicos

Símbolos comodín:
    * (asterisco) = sustituye exactamente una palabra
    # (almohadilla) = sustituye cero o más palabras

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

# Estadísticas
message_count = 0
messages_by_pattern = {}

def callback(ch, method, properties, body):
    """
    Función de callback que se ejecuta al recibir un mensaje.
    
    Args:
        ch: Canal de RabbitMQ
        method: Método de entrega (contiene routing_key)
        properties: Propiedades del mensaje
        body: Cuerpo del mensaje
    """
    global message_count, messages_by_pattern
    message_count += 1
    
    timestamp = datetime.now().strftime("%H:%M:%S")
    message_text = body.decode('utf-8')
    routing_key = method.routing_key
    
    # Contabilizar por patrón
    if routing_key not in messages_by_pattern:
        messages_by_pattern[routing_key] = 0
    messages_by_pattern[routing_key] += 1
    
    # Determinar color según nivel/gravedad
    key_parts = routing_key.split('.')
    color = "white"
    if len(key_parts) > 1:
        severity = key_parts[-1].lower()
        if severity == "error" or severity == "critical":
            color = "red"
        elif severity == "warning" or severity == "warn":
            color = "yellow"
        elif severity == "info":
            color = "cyan"
        elif severity == "debug":
            color = "dim"
    
    # Crear tabla de mensaje recibido
    msg_table = Table(
        title=f"Mensaje #{message_count} Recibido", 
        box=box.ROUNDED, 
        border_style=color
    )
    msg_table.add_column("Campo", style="cyan", no_wrap=True)
    msg_table.add_column("Valor", style="white")
    
    msg_table.add_row("Número", str(message_count))
    msg_table.add_row("Hora", timestamp)
    msg_table.add_row("Routing Key", f"[{color}]{routing_key}[/{color}]")
    if len(key_parts) > 1:
        msg_table.add_row("Área/Tipo", key_parts[0])
        msg_table.add_row("Gravedad/Subtipo", key_parts[1])
    msg_table.add_row("Mensaje", message_text)
    msg_table.add_row("Tamaño", f"{len(message_text)} caracteres")
    
    console.print("\n")
    console.print(msg_table)

def show_usage():
    """
    Muestra las instrucciones de uso del consumidor.
    """
    console.print(Panel.fit(
        "[bold red]Error: Se requiere al menos un patrón de suscripción[/bold red]\n\n"
        "[bold cyan]Uso:[/bold cyan]\n"
        f"  python {sys.argv[0]} [patron_binding] [otro_patron] ...\n\n"
        "[bold yellow]Ejemplos:[/bold yellow]\n"
        "  python telistener.py \"sistema.*\"           # Todos de sistema\n"
        "  python telistener.py \"*.error\"             # Todos los errores\n"
        "  python telistener.py \"sensor.#\"            # Todos de sensores\n"
        "  python telistener.py \"sistema.error\" \"app.error\"  # Específicos\n\n"
        "[bold white]Símbolos comodín:[/bold white]\n"
        "  [yellow]*[/yellow] = sustituye exactamente una palabra\n"
        "  [yellow]#[/yellow] = sustituye cero o más palabras",
        border_style="red",
        box=box.DOUBLE
    ))

def main():
    """
    Función principal que ejecuta el consumidor de mensajes tipo topic.
    """
    global message_count
    
    # Mostrar encabezado
    console.print(Panel.fit(
        "[bold cyan]CONSUMIDOR DE MENSAJES - PATRÓN TOPIC[/bold cyan]\n"
        "[yellow]Suscripción por Temas con RabbitMQ/CloudAMQP[/yellow]",
        border_style="cyan",
        box=box.DOUBLE
    ))
    
    # Obtener los patrones de suscripción (binding keys) de los argumentos
    binding_keys = sys.argv[1:]
    if not binding_keys:
        show_usage()
        sys.exit(1)
    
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
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='topic')
    console.print(f"[bold green]✓ Exchange '{EXCHANGE_NAME}' declarado (tipo: topic)[/bold green]")
    
    # Declarar cola temporal
    result = channel.queue_declare(queue='', exclusive=True)
    queue_name = result.method.queue
    console.print(f"[bold green]✓ Cola temporal creada: {queue_name}[/bold green]")
    console.print()
    
    # Enlazar la cola usando los patrones
    bindings_table = Table(title="Patrones de Suscripción Activos", box=box.ROUNDED)
    bindings_table.add_column("#", style="cyan", justify="center")
    bindings_table.add_column("Patrón de Binding", style="yellow")
    bindings_table.add_column("Descripción", style="white")
    
    for idx, binding_key in enumerate(binding_keys, 1):
        channel.queue_bind(
            exchange=EXCHANGE_NAME,
            queue=queue_name,
            routing_key=binding_key
        )
        
        # Generar descripción
        if '#' in binding_key and '*' in binding_key:
            desc = "Patrón complejo (múltiples comodines)"
        elif '#' in binding_key:
            desc = "Cero o más palabras"
        elif '*' in binding_key:
            desc = "Exactamente una palabra"
        else:
            desc = "Coincidencia exacta"
        
        bindings_table.add_row(str(idx), binding_key, desc)
    
    console.print(bindings_table)
    console.print()
    
    # Tabla de configuración
    config_table = Table(title="Configuración del Consumidor", box=box.ROUNDED)
    config_table.add_column("Parámetro", style="cyan", no_wrap=True)
    config_table.add_column("Valor", style="magenta")
    
    config_table.add_row("Exchange", EXCHANGE_NAME)
    config_table.add_row("Tipo", "topic (enrutamiento por patrones)")
    config_table.add_row("Cola", queue_name)
    config_table.add_row("Tipo de Cola", "Exclusiva y temporal")
    config_table.add_row("Patrones activos", str(len(binding_keys)))
    config_table.add_row("Auto-ACK", "Sí (automático)")
    config_table.add_row("Estado", "[bold green]Escuchando[/bold green]")
    
    console.print(config_table)
    console.print()
    
    # Panel de espera
    patterns_list = "\n".join([f"  • [yellow]{key}[/yellow]" for key in binding_keys])
    console.print(Panel(
        f"[bold white]Esperando mensajes que coincidan con:[/bold white]\n\n"
        f"{patterns_list}\n\n"
        "[dim]Presiona CTRL+C para detener el consumidor[/dim]",
        title="[bold green]Activo[/bold green]",
        border_style="green"
    ))
    
    # Suscribirse a la cola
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
        summary_table.add_row("Patrones suscritos", str(len(binding_keys)))
        summary_table.add_row("Exchange utilizado", EXCHANGE_NAME)
        summary_table.add_row("Routing keys únicas", str(len(messages_by_pattern)))
        
        console.print(summary_table)
        
        # Mostrar distribución por routing key
        if messages_by_pattern:
            console.print("\n")
            dist_table = Table(title="Distribución por Routing Key", box=box.SIMPLE)
            dist_table.add_column("Routing Key", style="yellow")
            dist_table.add_column("Cantidad", style="cyan", justify="center")
            dist_table.add_column("Porcentaje", style="white", justify="right")
            
            for key, count in sorted(messages_by_pattern.items(), key=lambda x: x[1], reverse=True):
                percentage = (count / message_count) * 100
                dist_table.add_row(key, str(count), f"{percentage:.1f}%")
            
            console.print(dist_table)
        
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