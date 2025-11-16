"""
WORKER (TRABAJADOR) - PROCESAMIENTO DE TAREAS
=============================================

Este script implementa un trabajador que consume y procesa tareas de una cola
de RabbitMQ (CloudAMQP). Utiliza el patrón de colas de trabajo (Work Queues)
para distribuir tareas entre múltiples trabajadores.

Características:
- Cola durable: Sobrevive a reinicios del servidor
- Mensajes persistentes: No se pierden datos
- QoS (Quality of Service): Prefetch de 1 tarea a la vez
- ACK manual: Confirma procesamiento exitoso
- Simulación de trabajo: Tiempo basado en complejidad
- Formato profesional con Rich

Uso:
    python worker.py

Nota: Puedes ejecutar múltiples instancias de este worker simultáneamente
      para balancear la carga de trabajo.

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

# Estadísticas
task_count = 0
total_processing_time = 0
tasks_completed = []

def callback(ch, method, properties, body):
    """
    Función de callback que procesa cada tarea recibida.
    
    Args:
        ch: Canal de RabbitMQ
        method: Método de entrega
        properties: Propiedades del mensaje
        body: Cuerpo del mensaje (tarea)
    """
    global task_count, total_processing_time, tasks_completed
    task_count += 1
    
    message = body.decode('utf-8')
    timestamp = datetime.now().strftime("%H:%M:%S")
    
    # Calcular tiempo de procesamiento (número de puntos)
    processing_time = message.count('.')
    
    # Mostrar tarea recibida
    task_table = Table(title=f"Tarea #{task_count} Recibida", box=box.ROUNDED, border_style="yellow")
    task_table.add_column("Campo", style="cyan", no_wrap=True)
    task_table.add_column("Valor", style="white")
    
    task_table.add_row("Número de Tarea", str(task_count))
    task_table.add_row("Hora de Recepción", timestamp)
    task_table.add_row("Descripción", message)
    task_table.add_row("Complejidad", f"{processing_time} segundo(s)")
    task_table.add_row("Estado", "[yellow]Procesando...[/yellow]")
    
    console.print("\n")
    console.print(task_table)
    
    # Simular procesamiento con barra de progreso
    with Progress(
        SpinnerColumn(),
        TextColumn("[bold blue]{task.description}"),
        BarColumn(),
        TimeElapsedColumn(),
        console=console
    ) as progress:
        task_progress = progress.add_task(
            f"[cyan]Procesando tarea {task_count}...", 
            total=processing_time
        )
        
        for i in range(processing_time):
            time.sleep(1)
            progress.update(task_progress, advance=1)
    
    # Registrar tarea completada
    completion_time = datetime.now().strftime("%H:%M:%S")
    total_processing_time += processing_time
    
    tasks_completed.append({
        'numero': task_count,
        'mensaje': message,
        'complejidad': processing_time,
        'hora_inicio': timestamp,
        'hora_fin': completion_time
    })
    
    # Mostrar resultado
    result_table = Table(title=f"Tarea #{task_count} Completada", box=box.ROUNDED, border_style="green")
    result_table.add_column("Campo", style="cyan", no_wrap=True)
    result_table.add_column("Valor", style="white")
    
    result_table.add_row("Descripción", message)
    result_table.add_row("Tiempo de Procesamiento", f"{processing_time} segundo(s)")
    result_table.add_row("Hora de Inicio", timestamp)
    result_table.add_row("Hora de Finalización", completion_time)
    result_table.add_row("Estado", "[bold green]✓ Completada[/bold green]")
    
    console.print(result_table)
    
    # Acuse de recibo para liberar al trabajador
    ch.basic_ack(delivery_tag=method.delivery_tag)
    console.print("[dim]ACK enviado al servidor[/dim]")

def main():
    """
    Función principal que ejecuta el worker.
    """
    global task_count
    
    # Mostrar encabezado
    console.print(Panel.fit(
        "[bold cyan]WORKER - PROCESADOR DE TAREAS[/bold cyan]\n"
        "[yellow]Sistema de Colas de Trabajo con RabbitMQ/CloudAMQP[/yellow]",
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
    
    # Declarar la cola durable
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    console.print(f"[bold green]✓ Cola '{QUEUE_NAME}' declarada (durable=True)[/bold green]")
    
    # Configurar QoS
    channel.basic_qos(prefetch_count=1)
    console.print("[bold green]✓ QoS configurado (prefetch_count=1)[/bold green]")
    
    # Tabla de configuración
    config_table = Table(title="Configuración del Worker", box=box.ROUNDED)
    config_table.add_column("Parámetro", style="cyan", no_wrap=True)
    config_table.add_column("Valor", style="magenta")
    
    config_table.add_row("Cola", QUEUE_NAME)
    config_table.add_row("Tipo de Cola", "Durable (persistente)")
    config_table.add_row("Prefetch Count", "1 (procesa 1 tarea a la vez)")
    config_table.add_row("Modo ACK", "Manual (confirma después de procesar)")
    config_table.add_row("Servidor", "CloudAMQP")
    config_table.add_row("Estado", "[bold green]Esperando tareas...[/bold green]")
    
    console.print(config_table)
    console.print()
    
    # Panel de espera
    console.print(Panel(
        f"[bold white]Esperando tareas en la cola '[cyan]{QUEUE_NAME}[/cyan]'...[/bold white]\n\n"
        "[dim]El worker procesará las tareas de forma secuencial.\n"
        "Presiona CTRL+C para detener el worker[/dim]",
        title="[bold green]Activo[/bold green]",
        border_style="green"
    ))
    
    # Consumir mensajes
    channel.basic_consume(queue=QUEUE_NAME, on_message_callback=callback)
    
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        console.print("\n")
        
        # Mostrar resumen final
        summary_table = Table(title="Resumen de Sesión del Worker", box=box.DOUBLE, border_style="cyan")
        summary_table.add_column("Métrica", style="cyan", no_wrap=True)
        summary_table.add_column("Valor", style="white", justify="right")
        
        summary_table.add_row("Total de tareas procesadas", str(task_count))
        summary_table.add_row("Tiempo total de procesamiento", f"{total_processing_time} segundo(s)")
        if task_count > 0:
            avg_time = total_processing_time / task_count
            summary_table.add_row("Tiempo promedio por tarea", f"{avg_time:.2f} segundo(s)")
        summary_table.add_row("Cola utilizada", QUEUE_NAME)
        
        console.print(summary_table)
        
        # Mostrar detalle de tareas si hay
        if tasks_completed:
            console.print("\n")
            detail_table = Table(title="Detalle de Tareas Completadas", box=box.SIMPLE)
            detail_table.add_column("#", style="cyan", justify="center")
            detail_table.add_column("Tarea", style="white")
            detail_table.add_column("Tiempo", style="yellow", justify="center")
            
            for task in tasks_completed:
                detail_table.add_row(
                    str(task['numero']),
                    task['mensaje'],
                    f"{task['complejidad']}s"
                )
            
            console.print(detail_table)
        
        console.print("\n[bold yellow]Interrupción recibida. Cerrando conexión...[/bold yellow]")
        connection.close()
        console.print("[bold green]✓ Conexión cerrada correctamente[/bold green]")
        
        console.print(Panel(
            "[bold white]El worker se ha detenido. Las tareas no procesadas permanecen en la cola.[/bold white]",
            title="[bold cyan]Finalizado[/bold cyan]",
            border_style="cyan"
        ))

if __name__ == "__main__":
    main()