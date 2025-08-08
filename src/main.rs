use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use csv::Reader;
use serde::{Deserialize, Serialize};
use glob::Pattern;
use tracing::{debug, error, info, span, warn, Level};
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};
use dotenv::dotenv;

#[macro_use]
extern crate dotenv_codegen;

#[derive(Debug, Deserialize, Clone)]
struct FileRule {
    filepattern: String,
    source: String,
    destination: String,
}

#[derive(Debug, Clone)]
struct PendingFile {
    path: PathBuf,
    size: u64,
    last_modified: SystemTime,
    rule: FileRule,
}

#[derive(Debug, Serialize, Deserialize)]
struct ProcessedFile {
    source_path: PathBuf,
    dest_path: PathBuf,
    checksum: String,
    processed_at: SystemTime,
}

#[derive(Debug, Serialize)]
struct CopyLogEntry {
    timestamp: String,
    operation: String,
    source_path: String,
    dest_path: String,
    file_size: u64,
    checksum: String,
    duration_ms: u64,
    rule_pattern: String,
    status: String,
    details: String,
}

struct FileLogger {
    // log_file: PathBuf,
    csv_base_path: PathBuf,
    current_day: String,
    current_csv_file: PathBuf,
}

impl FileLogger {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let csv_path = dotenv!("OUT_DIR");
        println!("CSV Output Location: {}",csv_path);
        // let mut log_file = PathBuf::from(format!("{}/file_watcher",csv_path.to_string()));
        let csv_base_path = PathBuf::from(format!("{}/copy_operations",csv_path.to_string()));
        
        // Get current day and create initial CSV file
        let current_day = chrono::Local::now().format("%Y-%m-%d").to_string();
        let current_csv_file = Self::get_csv_path(&csv_base_path, &current_day);
        // log_file = Self::get_csv_path(&log_file,&current_day);
        
        if !csv_base_path.exists() {
            fs::create_dir_all(&csv_base_path)?;
            println!("Folder created successfully: {}", csv_path.to_string());
        } 

        // Create CSV header if file doesn't exist
        if !current_csv_file.exists() {
            let mut csv_file = OpenOptions::new()
                .create(true)
                .write(true)
                .append(true)
                .open(&current_csv_file)?;
            
            writeln!(csv_file, "timestamp,operation,source_path,dest_path,file_size,checksum,duration_ms,rule_pattern,status,details")?;
        }
        
        Ok(FileLogger {
            // log_file,
            csv_base_path,
            current_day,
            current_csv_file,
        })
    }
    
    fn get_csv_path(base_path: &Path, date: &str) -> PathBuf {
        base_path.with_extension(format!("{}.csv", date))
    }
    
    fn ensure_current_day(&mut self) -> Result<(), std::io::Error> {
        let today = chrono::Local::now().format("%Y-%m-%d").to_string();
        
        if today != self.current_day {
            self.current_day = today;
            self.current_csv_file = Self::get_csv_path(&self.csv_base_path, &self.current_day);
            
            // Create new file with headers if it doesn't exist
            if !self.current_csv_file.exists() {
                let mut csv_file = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .append(true)
                    .open(&self.current_csv_file)?;
                
                writeln!(csv_file, "timestamp,operation,source_path,dest_path,file_size,checksum,duration_ms,rule_pattern,status,details")?;
            }
        }
        Ok(())
    }
    
    fn log_copy_operation(&mut self, entry: &CopyLogEntry) {
        // Ensure we're writing to the correct day's file
        if let Err(e) = self.ensure_current_day() {
            error!(error = %e, "Failed to ensure current day CSV file");
            return;
        }
        
        // Log to console
        println!("{} - {} -> {} ({} bytes, {}ms) [{}] {}", 
                entry.operation,
                entry.source_path,
                entry.dest_path,
                entry.file_size,
                entry.duration_ms,
                entry.status,
                entry.details);
        
        // Log to daily CSV file
        if let Ok(mut csv_file) = OpenOptions::new()
            .create(true)
            .write(true)
            .append(true)
            .open(&self.current_csv_file) {
            
            let csv_line = format!(
                "{},{},{},{},{},{},{},{},{},{}\n",
                entry.timestamp,
                entry.operation,
                Self::escape_csv(&entry.source_path),
                Self::escape_csv(&entry.dest_path),
                entry.file_size,
                entry.checksum,
                entry.duration_ms,
                Self::escape_csv(&entry.rule_pattern),
                entry.status,
                Self::escape_csv(&entry.details)
            );
            
            if let Err(e) = csv_file.write_all(csv_line.as_bytes()) {
                error!(error = %e, "Failed to write to CSV file");
            }
        }
    }
    
    fn format_timestamp(time: SystemTime) -> String {
        let duration = time.duration_since(UNIX_EPOCH).unwrap_or_default();
        let secs = duration.as_secs();
        let millis = duration.subsec_millis();
        
        // Simple timestamp format: YYYY-MM-DD HH:MM:SS.mmm
        let dt = chrono::DateTime::from_timestamp(secs as i64, millis * 1_000_000)
            .unwrap_or_default();
        dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
    }
    
    fn escape_csv(s: &str) -> String {
        if s.contains(',') || s.contains('"') || s.contains('\n') {
            format!("\"{}\"", s.replace('"', "\"\""))
        } else {
            s.to_string()
        }
    }
}

struct FileWatcher {
    rules: Vec<FileRule>,
    pending_files: HashMap<PathBuf, PendingFile>,
    processed_files: Vec<ProcessedFile>,
    stability_duration: Duration,
    last_event_time: Instant,
    logger: FileLogger,
}

impl FileWatcher {
    fn new(config_path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let rules = Self::load_config(config_path)?;
        let logger = FileLogger::new()?;
        
        info!(rules_count = rules.len(), "File Watcher starting up");
        
        // Log all configured rules for debugging
        for (index, rule) in rules.iter().enumerate() {
            debug!(
                rule_index = index,
                pattern = %rule.filepattern,
                source = %rule.source,
                destination = %rule.destination,
                "Loaded file rule"
            );
        }
        
        Ok(FileWatcher {
            rules,
            pending_files: HashMap::new(),
            processed_files: Vec::new(),
            stability_duration: Duration::from_secs(3),
            last_event_time: Instant::now(),
            logger,
        })
    }

    fn load_config(config_path: &str) -> Result<Vec<FileRule>, Box<dyn std::error::Error>> {
        let mut reader = Reader::from_path(config_path)?;
        let mut rules = Vec::new();
        
        for result in reader.deserialize() {
            let rule: FileRule = result?;
            rules.push(rule);
        }
        
        Ok(rules)
    }

    fn find_matching_rule(&self, file_path: &Path) -> Option<&FileRule> {
        let filename = file_path.file_name()?.to_str()?;
        
        for rule in &self.rules {
            if let Ok(pattern) = Pattern::new(&rule.filepattern) {
                if pattern.matches(filename) && file_path.starts_with(&rule.source) {
                    return Some(rule);
                }
            }
        }
        None
    }

    // #[instrument(skip(self), fields(file_path = %path.display()))]
    fn handle_file_event(&mut self, path: PathBuf) {
        self.last_event_time = Instant::now();
        
        // debug!("File event detected");
        
        if let Some(rule) = self.find_matching_rule(&path) {
            let rule_clone = rule.clone();
            
            // info!(
            //     pattern = %rule.filepattern,
            //     source_dir = %rule.source,
            //     dest_dir = %rule.destination,
            //     "File matched rule - will be processed"
            // );
            
            if let Ok(metadata) = fs::metadata(&path) {
                let current_size = metadata.len();
                let now = SystemTime::now();

                // To avoid double borrowing, check existence first, then mutate if needed
                let needs_update = self.pending_files.get(&path)
                    .map(|pending| pending.size != current_size)
                    .unwrap_or(false);

                if needs_update {
                    if let Some(pending) = self.pending_files.get_mut(&path) {
                        pending.size = current_size;
                        pending.last_modified = now;

                        debug!(
                            old_size = pending.size,
                            new_size = current_size,
                            "File size changed - resetting stability timer"
                        );
                    }
                } else if !self.pending_files.contains_key(&path) {
                    info!(
                        file_size = current_size,
                        pattern = %rule.filepattern,
                        "New file detected and queued for processing"
                    );

                    self.pending_files.insert(path.clone(), PendingFile {
                        path: path.clone(),
                        size: current_size,
                        last_modified: now,
                        rule: rule_clone,
                    });
                }
            } else {
                warn!("File became inaccessible, removing from pending");
                self.pending_files.remove(&path);
            }
        } else {
            // Log files that don't match any rules
            debug!("File does not match any configured rules - ignoring");
            
            // Check if file is in any of our watched directories
            let in_watched_dir = self.rules.iter().any(|rule| {
                path.starts_with(&rule.source)
            });
            
            if in_watched_dir {
                debug!(
                    filename = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown"),
                    available_patterns = ?self.rules.iter().map(|r| &r.filepattern).collect::<Vec<_>>(),
                    "File in watched directory but no pattern match"
                );
            }
        }
    }

    // #[instrument(skip(self))]
    fn check_stable_files(&mut self) {
        let now = SystemTime::now();
        let mut files_to_copy = Vec::new();
        let mut files_checked = 0;
        let mut stable_files = 0;

        for (path, pending) in &self.pending_files {
            files_checked += 1;
            
            if let Ok(elapsed) = now.duration_since(pending.last_modified) {
                if elapsed >= self.stability_duration {
                    stable_files += 1;
                    
                    info!(
                        file_path = %path.display(),
                        stable_duration = ?elapsed,
                        required_duration = ?self.stability_duration,
                        "File is stable and ready for copying"
                    );
                    
                    if let Ok(metadata) = fs::metadata(path) {
                        if metadata.len() == pending.size {
                            files_to_copy.push((path.clone(), pending.clone()));
                        } else {
                            warn!(
                                file_path = %path.display(),
                                expected_size = pending.size,
                                actual_size = metadata.len(),
                                "File size changed during stability check"
                            );
                        }
                    } else {
                        warn!(
                            file_path = %path.display(),
                            "File became inaccessible during stability check"
                        );
                        files_to_copy.push((path.clone(), pending.clone()));
                    }
                } else {
                    let remaining = self.stability_duration.saturating_sub(elapsed);
                    debug!(
                        file_path = %path.display(),
                        remaining_time = ?remaining,
                        "File still stabilizing, waiting"
                    );
                }
            }
        }

        if files_checked > 0 {
            debug!(
                total_pending = files_checked,
                stable_files = stable_files,
                ready_to_copy = files_to_copy.len(),
                "Stability check completed"
            );
        }

        for (path, pending) in files_to_copy {
            if path.exists() {
                info!(
                    file_path = %path.display(),
                    file_size = pending.size,
                    pattern = %pending.rule.filepattern,
                    "Starting file copy operation"
                );
                self.copy_file(&pending);
            } else {
                info!(file_path = %path.display(), "File was deleted before copying");
            }
            self.pending_files.remove(&path);
        }
    }

    // #[instrument(skip(self), fields(
    //     source = %pending.path.display(),
    //     destination = %pending.rule.destination,
    //     pattern = %pending.rule.filepattern
    // ))]
    fn copy_file(&mut self, pending: &PendingFile) {
        let dest_dir = Path::new(&pending.rule.destination);
        debug!("Starting file copy operation");
        
        if let Err(e) = fs::create_dir_all(dest_dir) {
            error!(error = %e, "Failed to create destination directory");
            return;
        }

        if let Some(filename) = pending.path.file_name() {
            let dest_path = dest_dir.join(filename);
            
            debug!(dest_file = %dest_path.display(), "Destination path determined");
            
            // Skip if already copied and verified
            if self.is_file_already_copied(&pending.path, &dest_path) {
                info!("File already exists and is verified - skipping");
                
                let entry = CopyLogEntry {
                    timestamp: FileLogger::format_timestamp(SystemTime::now()),
                    operation: "SKIP".to_string(),
                    source_path: pending.path.to_string_lossy().to_string(),
                    dest_path: dest_path.to_string_lossy().to_string(),
                    file_size: pending.size,
                    checksum: self.calculate_checksum(&dest_path),
                    duration_ms: 0,
                    rule_pattern: pending.rule.filepattern.clone(),
                    status: "SUCCESS".to_string(),
                    details: "File already exists and verified".to_string(),
                };
                
                self.logger.log_copy_operation(&entry);
                return;
            }
            
            // Handle .lst files specially
            if pending.path.extension().and_then(|s| s.to_str()) == Some("lst") {
                info!("Processing .lst file with batch operations");
                self.handle_lst_file(pending, dest_dir);
            } else {
                info!("Processing single file");
                self.copy_single_file(&pending.path, &dest_path, &pending.rule.filepattern);
            }
        } else {
            warn!("Could not determine filename from path");
        }
    }

    // #[instrument(skip(self), fields(
    //     source = %source.display(),
    //     dest = %dest.display(),
    //     pattern = %pattern
    // ))]
    fn copy_single_file(&mut self, source: &Path, dest: &Path, pattern: &str) {
        let start_time = Instant::now();
        
        debug!("Starting single file copy");
        
        match fs::copy(source, dest) {
            Ok(bytes) => {
                let duration = start_time.elapsed();
                info!(bytes_copied = bytes, duration_ms = duration.as_millis(), "File copy completed");
                
                if self.verify_copy(source, dest) {
                    let checksum = self.calculate_checksum(dest);
                    info!(checksum = %checksum, "File verification successful");
                    println!("✅ File Verification Successful: {}", dest.display());
                    // Log successful copy
                    let entry = CopyLogEntry {
                        timestamp: FileLogger::format_timestamp(SystemTime::now()),
                        operation: "COPY".to_string(),
                        source_path: source.to_string_lossy().to_string(),
                        dest_path: dest.to_string_lossy().to_string(),
                        file_size: bytes,
                        checksum: checksum.clone(),
                        duration_ms: duration.as_millis() as u64,
                        rule_pattern: pattern.to_string(),
                        status: "SUCCESS".to_string(),
                        details: "File copied and verified successfully".to_string(),
                    };
                    
                    self.logger.log_copy_operation(&entry);
                    self.record_processed_file(source, dest);
                } else {
                    error!("File verification failed - removing destination file");
                    println!("❌ Verification failed, removing: {}", dest.display());
                    let _ = fs::remove_file(dest);
                    
                    // Log verification failure
                    let entry = CopyLogEntry {
                        timestamp: FileLogger::format_timestamp(SystemTime::now()),
                        operation: "COPY".to_string(),
                        source_path: source.to_string_lossy().to_string(),
                        dest_path: dest.to_string_lossy().to_string(),
                        file_size: bytes,
                        checksum: String::new(),
                        duration_ms: duration.as_millis() as u64,
                        rule_pattern: pattern.to_string(),
                        status: "FAILED".to_string(),
                        details: "File verification failed after copy".to_string(),
                    };
                    
                    self.logger.log_copy_operation(&entry);
                }
            }
            Err(e) => {
                let duration = start_time.elapsed();
                error!(error = %e, duration_ms = duration.as_millis(), "File copy failed");
                
                // Log copy failure
                let entry = CopyLogEntry {
                    timestamp: FileLogger::format_timestamp(SystemTime::now()),
                    operation: "COPY".to_string(),
                    source_path: source.to_string_lossy().to_string(),
                    dest_path: dest.to_string_lossy().to_string(),
                    file_size: 0,
                    checksum: String::new(),
                    duration_ms: duration.as_millis() as u64,
                    rule_pattern: pattern.to_string(),
                    status: "FAILED".to_string(),
                    details: format!("Copy operation failed: {}", e),
                };
                
                self.logger.log_copy_operation(&entry);
            }
        }
    }

    // #[instrument(skip(self), fields(
    //     lst_file = %pending.path.display(),
    //     dest_dir = %dest_dir.display()
    // ))]
    fn handle_lst_file(&mut self, pending: &PendingFile, dest_dir: &Path) {
        info!("Processing .lst file with batch operations");
        println!("📋 Processing .lst file: {}", pending.path.display());
        // Copy the .lst file itself
        if let Some(filename) = pending.path.file_name() {
            let dest_path = dest_dir.join(filename);
            debug!(lst_dest = %dest_path.display(), "Copying .lst file itself");
            self.copy_single_file(&pending.path, &dest_path, &pending.rule.filepattern);
        }

        // Process files listed in the .lst file
        match fs::read_to_string(&pending.path) {
            Ok(content) => {
                let source_dir = Path::new(&pending.rule.source);
                let mut copied = 0;
                let mut total = 0;
                let mut missing = 0;

                info!("Reading .lst file content");

                for (line_num, line) in content.lines().enumerate() {
                    let line = line.trim();
                    if line.is_empty() || line.starts_with('#') {
                        continue;
                    }

                    total += 1;
                    let file_path = if Path::new(line).is_absolute() {
                        PathBuf::from(line)
                    } else {
                        source_dir.join(line)
                    };

                    debug!(
                        line_number = line_num + 1,
                        item_path = %file_path.display(),
                        relative_path = line,
                        "Processing .lst item"
                    );

                    if file_path.exists() && file_path.is_file() {
                        if let Some(filename) = file_path.file_name() {
                            let dest_file_path = dest_dir.join(filename);
                            info!(
                                src = %file_path.display(),
                                dst = %dest_file_path.display(),
                                "Copying .lst item"
                            );
                            self.copy_single_file(&file_path, &dest_file_path, "*.lst_item");
                            copied += 1;
                        }
                    } else {
                        missing += 1;
                        warn!(
                            line_number = line_num + 1,
                            missing_file = line,
                            resolved_path = %file_path.display(),
                            "LST item not found or not a file"
                        );
                    }
                }

                info!(
                    total_items = total,
                    copied_items = copied,
                    missing_items = missing,
                    success_rate = if total > 0 { (copied as f64 / total as f64) * 100.0 } else { 0.0 },
                    "LST processing completed"
                );
            }
            Err(e) => {
                error!(error = %e, "Failed to read .lst file content");
            }
        }
    }

    fn verify_copy(&self, source: &Path, dest: &Path) -> bool {
        // Quick size check first
        if let (Ok(src_meta), Ok(dest_meta)) = (fs::metadata(source), fs::metadata(dest)) {
            if src_meta.len() != dest_meta.len() {
                return false;
            }
            // For files larger than 1MB, also check checksums
            if src_meta.len() > 1_000_000 {
                return self.calculate_checksum(source) == self.calculate_checksum(dest);
            }
            return true;
        }
        false
    }

    fn calculate_checksum(&self, path: &Path) -> String {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        use std::io::Read;

        let mut file = match fs::File::open(path) {
            Ok(f) => f,
            Err(_) => return String::new(),
        };

        let mut hasher = DefaultHasher::new();
        let mut buffer = [0; 8192];
        
        loop {
            match file.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => buffer[..n].hash(&mut hasher),
                Err(_) => return String::new(),
            }
        }

        format!("{:x}", hasher.finish())
    }

    fn is_file_already_copied(&self, source: &Path, dest: &Path) -> bool {
        if !dest.exists() {
            return false;
        }

        // Check if we have a record of this file
        for processed in &self.processed_files {
            if processed.source_path == source && processed.dest_path == dest {
                return self.verify_copy(source, dest);
            }
        }

        // If no record, verify anyway
        self.verify_copy(source, dest)
    }

    fn record_processed_file(&mut self, source: &Path, dest: &Path) {
        let checksum = self.calculate_checksum(dest);
        let processed = ProcessedFile {
            source_path: source.to_path_buf(),
            dest_path: dest.to_path_buf(),
            checksum,
            processed_at: SystemTime::now(),
        };

        // Remove any existing record for this source
        self.processed_files.retain(|p| p.source_path != *source);
        self.processed_files.push(processed);

        // Keep only recent records (last 500 files)
        if self.processed_files.len() > 500 {
            self.processed_files.drain(0..50);
        }
    }

    fn health_check(&self) {
        let since_last_event = Instant::now().duration_since(self.last_event_time);
        
        info!(
            last_event_seconds_ago = since_last_event.as_secs(),
            pending_files_count = self.pending_files.len(),
            processed_files_count = self.processed_files.len(),
            "Health check status"
        );
        println!("💓 Health check - Last event: {}s ago, Pending: {}", 
                since_last_event.as_secs(), self.pending_files.len());
        
        if self.pending_files.len() > 100 {
            warn!(
                pending_count = self.pending_files.len(),
                "High number of pending files detected"
            );
        }
        
        // Check if any watched directories are missing
        let missing_dirs: Vec<&str> = self.rules.iter()
            .filter(|rule| !Path::new(&rule.source).exists())
            .map(|rule| rule.source.as_str())
            .collect();
            
        if !missing_dirs.is_empty() {
            warn!(
                missing_directories = ?missing_dirs,
                "Some watched directories are missing"
            );
        }
    }

    // #[instrument(skip(self))]
    fn run(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let (tx, rx) = mpsc::channel();
        let running = Arc::new(AtomicBool::new(true));
        let r = running.clone();
        
        // Graceful shutdown handler
        ctrlc::set_handler(move || {
            info!("Shutdown signal received - initiating graceful shutdown");
            r.store(false, Ordering::SeqCst);
        })?;

        // Create file system watcher
        let mut watcher = RecommendedWatcher::new(
            move |res: Result<Event, notify::Error>| {
                if let Ok(event) = res {
                    let _ = tx.send(event);
                }
            },
            Config::default(),
        )?;

        // Watch all source directories
        let mut watched_dirs = 0;
        for rule in &self.rules {
            let source_path = Path::new(&rule.source);
            if source_path.exists() {
                watcher.watch(source_path, RecursiveMode::Recursive)?;
                info!(
                    directory = %rule.source,
                    pattern = %rule.filepattern,
                    destination = %rule.destination,
                    "Started watching directory"
                );
                println!("👀 Watching: {}", rule.source);
                watched_dirs += 1;
            } else {
                warn!(
                    directory = %rule.source,
                    "Source directory doesn't exist - skipping"
                );
                println!("⚠️  Source directory doesn't exist: {}", rule.source);
            }
        }

        info!(
            watched_directories = watched_dirs,
            total_rules = self.rules.len(),
            stability_duration_secs = self.stability_duration.as_secs(),
            "File watcher started successfully"
        );
        println!("🚀 File watcher started! Press Ctrl+C to stop.");

        let mut last_health_check = Instant::now();
        let mut events_processed = 0;

        // Main event loop
        while running.load(Ordering::SeqCst) {
            // Handle file system events
            if let Ok(event) = rx.recv_timeout(Duration::from_millis(500)) {
                let event_span = span!(Level::DEBUG, "file_event", 
                    event_kind = ?event.kind, 
                    paths_count = event.paths.len()
                );
                let _enter = event_span.enter();
                
                events_processed += 1;
                debug!("Received file system event");
                
                match event.kind {
                    EventKind::Create(_) | EventKind::Modify(_) => {
                        for path in event.paths {
                            if path.is_file() {
                                debug!(file_path = %path.display(), "Processing file event");
                                self.handle_file_event(path);
                            } else {
                                debug!(path = %path.display(), "Ignoring non-file event");
                            }
                        }
                    }
                    EventKind::Remove(_) => {
                        for path in event.paths {
                            debug!(removed_path = %path.display(), "File removed");
                            self.pending_files.remove(&path);
                        }
                    }
                    _ => {
                        debug!("Ignoring other event type");
                    }
                }
            }

            // Process stable files
            self.check_stable_files();

            // Periodic health check
            if last_health_check.elapsed() > Duration::from_secs(300) {
                debug!(events_processed_since_last_check = events_processed, "Performing health check");
                self.health_check();
                last_health_check = Instant::now();
                events_processed = 0;
            }

            thread::sleep(Duration::from_millis(100));
        }

        // Graceful shutdown processing
        info!("Processing remaining files before shutdown");
        println!("📦 Processing remaining files...");
        self.check_stable_files();
        
        if !self.pending_files.is_empty() {
            warn!(
                remaining_files = self.pending_files.len(),
                "Files still pending after initial shutdown processing"
            );
            
            // Log what files are still pending
            for (path, pending) in &self.pending_files {
                if let Ok(elapsed) = SystemTime::now().duration_since(pending.last_modified) {
                    let remaining = self.stability_duration.saturating_sub(elapsed);
                    debug!(
                        file_path = %path.display(),
                        remaining_stability_time = ?remaining,
                        "File still pending during shutdown"
                    );
                }
            }
            
            info!("Waiting additional time for files to stabilize");
            println!("⏳ Waiting for {} pending files...", self.pending_files.len());
            thread::sleep(Duration::from_secs(5));
            self.check_stable_files();
        }

        info!(
            final_pending_count = self.pending_files.len(),
            total_processed = self.processed_files.len(),
            "File watcher stopped gracefully"
        );
        println!("✅ File watcher stopped gracefully.");
        Ok(())
    }
}

fn main() {
    dotenv().ok();
    // Initialize tracing subscriber with environment filter
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"));
    let filename_prefix = "file_watcher_";
    let tmp_dir = dotenv!("LOG_DIR"); //"./".to_string();
    tracing_subscriber::registry()
        .with(fmt::layer()
            //.with_target(true)
            .with_thread_ids(true)
            .with_line_number(true)
        )
        .with(filter)
        .with(tracing_subscriber::fmt::layer()
            .with_writer(RollingFileAppender::builder()
                .rotation(Rotation::DAILY)
                .filename_prefix(filename_prefix)
                .filename_suffix("log")
                .build(&tmp_dir).unwrap()))
        .init();

    info!("Starting File Watcher application");
    
    let config_file = "file_rules.csv";
    
    // Create example config if it doesn't exist
    if !Path::new(config_file).exists() {
        let example_csv = r#"filepattern,source,destination
*.txt,/tmp/input,/tmp/output
*.pdf,/home/user/documents,/home/user/backup
data_*.csv,/var/logs,/var/backup/logs"#;
        
        if fs::write(config_file, example_csv).is_ok() {
            info!(config_file = %config_file, "Created example config file");
            println!("📝 Created example config file: {}", config_file);
            println!("Edit the file with your desired patterns and restart.");
            println!();
            println!("Logging levels can be controlled with RUST_LOG environment variable:");
            println!("  RUST_LOG=debug cargo run    # Show all debug info");
            println!("  RUST_LOG=info cargo run     # Show info and above (default)");
            println!("  RUST_LOG=warn cargo run     # Show warnings and errors only");
        }
        return;
    }

    match FileWatcher::new(config_file) {
        Ok(mut watcher) => {
            if let Err(e) = watcher.run() {
                error!(error = %e, "File watcher encountered an error");
                eprintln!("File watcher error: {}", e);
            }
        }
        Err(e) => {
            error!(error = %e, "Failed to start file watcher");
            eprintln!("Failed to start file watcher: {}", e);
        }
    }
}


// Cargo.toml dependencies:cargo
/*
[dependencies]
notify = "6.1"
csv = "1.3"
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
glob = "0.3"
ctrlc = "3.4"
chrono = "0.4"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
tracing-appender = "0.2"
*/