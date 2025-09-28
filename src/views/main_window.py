import tkinter as tk
from tkinter import ttk, filedialog, messagebox
from typing import Optional
import threading

from ..database.manager import DatabaseManager
from ..parsers.file_parser import FileParser

class MainWindow:
    def __init__(self):
        self.root = tk.Tk()
        self.root.title("CAN Log Parser")
        self.root.geometry("600x400")
        
        # Database connection
        self.db = DatabaseManager()
        
        # File paths
        self.can_file: Optional[str] = None
        self.dbc_file: Optional[str] = None
        
        self.create_widgets()
        self.db.create_tables()
    
    def create_widgets(self):
        # File selection frame
        file_frame = ttk.LabelFrame(self.root, text="File Selection", padding="5 5 5 5")
        file_frame.pack(fill=tk.X, padx=5, pady=5)
        
        # CAN file selection
        ttk.Label(file_frame, text="CAN Log File:").grid(row=0, column=0, sticky=tk.W)
        self.can_path_var = tk.StringVar()
        ttk.Entry(file_frame, textvariable=self.can_path_var, width=50).grid(row=0, column=1, padx=5)
        ttk.Button(file_frame, text="Browse", command=self.select_can_file).grid(row=0, column=2)
        
        # DBC file selection
        ttk.Label(file_frame, text="DBC File:").grid(row=1, column=0, sticky=tk.W)
        self.dbc_path_var = tk.StringVar()
        ttk.Entry(file_frame, textvariable=self.dbc_path_var, width=50).grid(row=1, column=1, padx=5)
        ttk.Button(file_frame, text="Browse", command=self.select_dbc_file).grid(row=1, column=2)
        
        # Progress frame
        progress_frame = ttk.LabelFrame(self.root, text="Progress", padding="5 5 5 5")
        progress_frame.pack(fill=tk.X, padx=5, pady=5)
        
        self.progress_var = tk.StringVar(value="Ready")
        ttk.Label(progress_frame, textvariable=self.progress_var).pack(fill=tk.X)
        self.progress_bar = ttk.Progressbar(progress_frame, mode='determinate')
        self.progress_bar.pack(fill=tk.X, pady=5)
        
        # Action buttons
        button_frame = ttk.Frame(self.root)
        button_frame.pack(fill=tk.X, padx=5, pady=5)
        
        ttk.Button(button_frame, text="Process Files", command=self.process_files).pack(side=tk.RIGHT)
        ttk.Button(button_frame, text="Test DB Connection", command=self.test_connection).pack(side=tk.RIGHT, padx=5)
    
    def select_can_file(self):
        filename = filedialog.askopenfilename(
            filetypes=[("CAN Logs", "*.asc;*.blf"), ("All Files", "*.*")]
        )
        if filename:
            if FileParser.validate_file_size(filename):
                self.can_file = filename
                self.can_path_var.set(filename)
            else:
                messagebox.showerror("Error", "File is too large (max 700MB)")
                self.can_file = None
                self.can_path_var.set("")
    
    def select_dbc_file(self):
        filename = filedialog.askopenfilename(
            filetypes=[("DBC Files", "*.dbc"), ("All Files", "*.*")]
        )
        if filename:
            self.dbc_file = filename
            self.dbc_path_var.set(filename)
    
    def test_connection(self):
        if self.db.test_connection():
            messagebox.showinfo("Success", "Database connection successful!")
        else:
            messagebox.showerror("Error", "Could not connect to database")
    
    def process_files(self):
        if not self.can_file or not self.dbc_file:
            messagebox.showerror("Error", "Please select both CAN and DBC files")
            return
        
        # Start processing in a separate thread
        thread = threading.Thread(target=self._process_files_thread)
        thread.start()
    
    def _process_files_thread(self):
        try:
            # Parse DBC file
            self.progress_var.set("Parsing DBC file...")
            self.progress_bar["value"] = 25
            dbc_df = FileParser.parse_dbc_file(self.dbc_file)
            
            # Parse CAN file
            self.progress_var.set("Parsing CAN log...")
            self.progress_bar["value"] = 50
            can_df = FileParser.parse_can_file(self.can_file)
            
            # Save to database
            self.progress_var.set("Saving to database...")
            self.progress_bar["value"] = 75
            self.db.save_dbc_signals(dbc_df)
            self.db.save_can_messages(can_df)
            
            self.progress_bar["value"] = 100
            self.progress_var.set("Processing complete!")
            messagebox.showinfo("Success", "Files processed and saved to database!")
            
        except Exception as e:
            messagebox.showerror("Error", f"Error processing files: {str(e)}")
            self.progress_var.set("Error occurred")
        finally:
            self.progress_bar["value"] = 0
    
    def run(self):
        self.root.mainloop()