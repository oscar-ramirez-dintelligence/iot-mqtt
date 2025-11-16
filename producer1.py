"""
PRODUCTOR DE TAREAS - SISTEMA DE WORK QUEUES
============================================

Este script implementa un productor que envía tareas a una cola de trabajo
en RabbitMQ (CloudAMQP). Las tareas se distribuyen entre múltiples trabajadores
para procesamiento paralelo y balanceo de carga.

Características:
- Cola durable: Las tareas sobreviven a reinicios del servidor
- Mensajes persistentes: Los datos no se pierden
- Tareas con complejidad variable
- Formato profesional con Rich
- Estadísticas de envío en tiempo real

Uso:
    python subscriber1.py

Nota: Este script envía tareas que serán procesadas por workers.
      Ejecuta worker.py en otras terminales para procesar las tareas.

Autor: Sistema IoT - Maestría
Fecha: Noviembre 2025
"""

import pika
import time
import sys
import ssl
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TimeElapsedColumn
from rich import box
from datetime import datetime

# Inicializar consola Rich
console = Console()

# Configuración del sistema
CLOUDAMQP_URL = "amqps://uppmlhey:DRiu1ISkfyQQx_rsW7J_b432uDZTAeCe@possum.lmq.cloudamqp.com/uppmlhey"
QUEUE_NAME = 'task_queue_cloud'
TOTAL_TASKS = 10

def main():
    """
    Función principal que ejecuta el productor de tareas.
    """
    # Mostrar encabezado
    console.print(Panel.fit(
        "[bold cyan]PRODUCTOR DE TAREAS - WORK QUEUES[/bold cyan]\n"
        "[yellow]Sistema de Distribución de Tareas con RabbitMQ/CloudAMQP[/yellow]",
        border_style="cyan",
        box=box.DOUBLE
    ))
    
    # Tabla de configuración inicial
    config_table = Table(title="Configuración del Productor", box=box.ROUNDED)
    config_table.add_column("Parámetro", style="cyan", no_wrap=True)
    config_table.add_column("Valor", style="magenta")
    
    config_table.add_row("Cola de Destino", QUEUE_NAME)
    config_table.add_row("Tipo de Cola", "Durable (persistente)")
    config_table.add_row("Modo de Mensajes", "Persistente (delivery_mode=2)")
    config_table.add_row("Total de Tareas", str(TOTAL_TASKS))
    config_table.add_row("Servidor", "CloudAMQP")
    config_table.add_row("Protocolo", "AMQPS (seguro)")
    config_table.add_row("Fecha/Hora", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    
    console.print(config_table)
    console.print()
    
    # Establecer conexión
    console.print("[bold yellow]Estableciendo conexión con CloudAMQP...[/bold yellow]")
    
    # Configurar SSL/TLS
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    ssl_options = pika.SSLOptions(ssl_context, CLOUDAMQP_URL)
    
    params = pika.URLParameters(CLOUDAMQP_URL)
    params.ssl_options = ssl_options
    
    try:
        connection = pika.BlockingConnection(params)
        console.print("[bold green]✓ Conexión establecida exitosamente[/bold green]")
    except pika.exceptions.AMQPConnectionError as e:
        console.print(f"[bold red]✗ Error al conectar con CloudAMQP:[/bold red] {e}")
        sys.exit(1)
    
    channel = connection.channel()
    
    # Declarar la cola persistente
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    console.print(f"[bold green]✓ Cola '{QUEUE_NAME}' declarada (durable=True)[/bold green]")
    console.print()
    
    # Variables para estadísticas
    messages_sent = []
    send_times = []
    complexities = []
    start_total = time.time()
    
    # Panel de inicio de envío
    console.print(Panel(
        f"[bold white]Iniciando envío de {TOTAL_TASKS} tareas...[/bold white]\n\n"
        "[dim]Cada tarea tiene diferente complejidad (representada por puntos)[/dim]",
        title="[bold green]Enviando Tareas[/bold green]",
        border_style="green"
    ))
    console.print()
    
    # Bucle para enviar mensajes con barra de progreso
    with Progress(
        SpinnerColumn(),
        TextColumn("[bold blue]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        TimeElapsedColumn(),
        console=console
    ) as progress:
        
        task = progress.add_task("[cyan]Enviando tareas...", total=TOTAL_TASKS)
        
        for i in range(TOTAL_TASKS):
            start_time = time.time()
            
            # La complejidad de la tarea (puntos)
            complexity = (i % 5)
            message = f"Tarea {i+1}..." + "." * complexity
            
            # Publicar el mensaje con persistencia (delivery_mode=2)
            channel.basic_publish(
                exchange='',
                routing_key=QUEUE_NAME,
                body=message.encode('utf-8'),
                properties=pika.BasicProperties(
                    delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE
                ))
            
            end_time = time.time()
            send_duration = (end_time - start_time) * 1000  # milisegundos
            
            # Registrar estadísticas
            messages_sent.append(message)
            send_times.append(send_duration)
            complexities.append(complexity)
            
            # Mostrar en tabla
            task_table = Table(box=box.SIMPLE, show_header=False, border_style="dim")
            task_table.add_column("", style="cyan", no_wrap=True)
            task_table.add_column("", style="white")
            
            task_table.add_row(f"[{i+1:2d}/{TOTAL_TASKS}]", f"{message:25s}")
            task_table.add_row("Complejidad:", f"{complexity} segundo(s)")
            task_table.add_row("Tiempo envío:", f"{send_duration:.2f}ms")
            task_table.add_row("Estado:", "[green]✓ Enviado[/green]")
            
            console.print(task_table)
            console.print()
            
            progress.update(task, advance=1)
            time.sleep(0.5)
    
    end_total = time.time()
    total_duration = end_total - start_total
    
    # Cerrar conexión
    connection.close()
    
    console.print()
    console.print("[bold cyan]✓ Conexión cerrada correctamente[/bold cyan]")
    console.print()
    
    # Crear tabla de resumen
    summary_table = Table(
        title="Resumen de Envío de Tareas", 
        box=box.DOUBLE, 
        border_style="cyan"
    )
    summary_table.add_column("Métrica", style="cyan", no_wrap=True)
    summary_table.add_column("Valor", style="white", justify="right")
    
    summary_table.add_row("Total de tareas enviadas", str(len(messages_sent)))
    summary_table.add_row("Tiempo total de ejecución", f"{total_duration:.2f} segundos")
    summary_table.add_row("Tiempo promedio por mensaje", f"{sum(send_times)/len(send_times):.2f}ms")
    summary_table.add_row("Complejidad promedio", f"{sum(complexities)/len(complexities):.2f} segundo(s)")
    summary_table.add_row("Complejidad mínima", f"{min(complexities)} segundo(s)")
    summary_table.add_row("Complejidad máxima", f"{max(complexities)} segundo(s)")
    
    console.print(summary_table)
    console.print()
    
    # Tabla de distribución de complejidad
    complexity_counts = {}
    for c in complexities:
        complexity_counts[c] = complexity_counts.get(c, 0) + 1
    
    dist_table = Table(title="Distribución de Complejidad", box=box.ROUNDED)
    dist_table.add_column("Nivel", style="yellow", justify="center")
    dist_table.add_column("Cantidad", style="cyan", justify="center")
    dist_table.add_column("Porcentaje", style="white", justify="right")
    
    for level in sorted(complexity_counts.keys()):
        count = complexity_counts[level]
        percentage = (count / len(complexities)) * 100
        dist_table.add_row(
            f"{level}s",
            str(count),
            f"{percentage:.1f}%"
        )
    
    console.print(dist_table)
    console.print()
    
    # Panel informativo final
    console.print(Panel(
        f"[bold white]Las {TOTAL_TASKS} tareas han sido enviadas a la cola '[cyan]{QUEUE_NAME}[/cyan]'.[/bold white]\n\n"
        "Las tareas están ahora disponibles para ser procesadas por los workers.\n"
        "Cada worker procesará las tareas secuencialmente según su complejidad.\n\n"
        "[dim]Para procesar estas tareas, ejecuta:[/dim]\n"
        "  [yellow]python worker.py[/yellow]\n\n"
        "[dim]Puedes ejecutar múltiples workers en paralelo para distribuir la carga.[/dim]",
        title="[bold green]Tareas Encoladas[/bold green]",
        border_style="green"
    ))

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Proceso interrumpido por el usuario[/bold yellow]")
        sys.exit(0)
    except Exception as e:
        console.print(f"\n[bold red]Error inesperado:[/bold red] {e}")
        sys.exit(1)
