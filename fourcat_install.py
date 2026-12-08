"""
4CAT Installation of Selenium gecko webdriver and firefox browser
"""
import subprocess
import argparse
import re
import sys
import os
import shutil
import urllib.request

def find_fourcat_root():
    current_dir = os.path.dirname(os.path.abspath(__file__))
    
    while current_dir != os.path.dirname(current_dir):  # Stop at filesystem root
        if os.path.basename(current_dir) == 'config':
            # Found extensions folder, go one level up for 4CAT root
            return os.path.dirname(current_dir)
        current_dir = os.path.dirname(current_dir)
    
    return None

# Ensure the 4CAT root is in the system path
# This is necessary to import common modules like config_manager
fourcat_root = find_fourcat_root()
if fourcat_root and fourcat_root not in sys.path:
    sys.path.insert(0, fourcat_root)
try:
	from common.config_manager import ConfigManager
except ImportError:
	print("Error importing common.config_manager; please ensure you are running this script from the 4CAT root directory.")
	if fourcat_root:
		print(f"DEBUG: 4CAT root at {fourcat_root}")
	exit(1)


if __name__ == "__main__":
	config = ConfigManager()
	cli = argparse.ArgumentParser()
	cli.add_argument("--force", "-f", default=False,
					 help="Force installation of Firefox and Geckodriver even if already installed.",
					 action="store_true")
	cli.add_argument("--component", "-c", default="backend",
					 help="Which component of 4CAT to migrate. Nothing is installed when set to 'frontend'")  # Necessary to work with 4CAT migrate.py
	cli.add_argument("--no-pip", "-p", default=False,
					 help="Run pip to install any python requirements.",
					 action="store_true")
	args, extras = cli.parse_known_args()

	def run_command(command, error_message):
		"""
		Convenence function to run subprocess and check result
		"""
		result = subprocess.run(command.split(" "), stdout=subprocess.PIPE,
							stderr=subprocess.PIPE)

		if result.returncode != 0:
			print(error_message)
			print(command)
			print(result.stdout.decode("ascii"))
			print(result.stderr.decode("ascii"))
			exit(1)

		return result

	def pip_install():
		"""
		Install python requirements
		"""
		print("Installing python requirements")
		interpreter = sys.executable
		command = f"{interpreter} -m pip install -r requirements.txt"
		run_command(command, "Error installing python requirements")

	def install_apt_packages(packages, required=True):
		"""
		Install apt packages, retrying once after apt-get update when package indexes are stale.

		:param str packages: Space-separated list of packages
		:param bool required: If True, installation failure exits. If False, warns and continues.
		:return bool: True if installed successfully, else False
		"""
		command = f"apt-get install --no-install-recommends -y {packages}"
		result = subprocess.run(command.split(" "), stdout=subprocess.PIPE,
							stderr=subprocess.PIPE)

		if result.returncode == 0:
			return True

		stderr = result.stderr.decode("ascii", errors="ignore")
		if "E: Unable to locate package" in stderr:
			print("Packages not found; updating apt-get package list")
			update_result = subprocess.run(["apt-get", "update"], stdout=subprocess.PIPE,
							stderr=subprocess.PIPE)
			if update_result.returncode != 0:
				if required:
					print("Error updating package list")
					print("Please run `apt-get update` manually")
					exit(1)
				print(f"Warning: Could not update apt package list while installing optional package(s): {packages}")
				return False

			result = subprocess.run(command.split(" "), stdout=subprocess.PIPE,
							stderr=subprocess.PIPE)
			if result.returncode == 0:
				return True

		if required:
			print("Error installing packages")
			print("Please install the following packages manually")
			print(packages)
			exit(1)

		print(f"Warning: Could not install optional package(s): {packages}")
		print("Selenium will continue in headless mode unless virtual display is installed later.")
		return False

	def get_package_version(package):
		"""
		Read a version from APT, for tools that cannot report their own

		:param str package:  Name of the APT package
		:return str:  Package name and version, or None if unavailable
		"""
		if shutil.which("dpkg-query") is None:
			return None

		try:
			result = subprocess.run(["dpkg-query", "--showformat=${Version}", "--show", package],
									stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
		except Exception:
			return None

		if result.returncode != 0:
			return None

		version = result.stdout.decode("utf-8", errors="replace").strip()
		return f"{package} {version}" if version else None

	def get_tool_version(tool, label, version_command=None, package=None):
		"""
		Describe an installed command line tool, if it is available

		Reports both whether the tool is usable and a human readable one line
		description, so the same call can be used to detect a tool and to
		report it in the log.

		:param str tool:  Name of the executable to look for
		:param str label:  Name of the tool, used in the description
		:param list version_command:  Command that makes the tool print its
		version. When None the tool is not run at all, for tools such as Xvfb
		that have no version flag and would try to start a display server.
		:param str package:  APT package to read the version from when the tool
		does not report a usable one itself
		:return tuple:  (bool: usable, str: description)
		"""
		tool_path = shutil.which(tool)
		if tool_path is None:
			return False, f"{label}: not installed"

		usable = True
		version = None
		if version_command:
			try:
				result = subprocess.run(version_command, stdout=subprocess.PIPE,
										stderr=subprocess.PIPE, timeout=60)
			except Exception as e:
				return False, f"{label}: installed at {tool_path}, but could not be run ({e})"

			usable = (result.returncode == 0)
			if usable:
				# only trust stdout: Firefox prints sandbox warnings to stderr
				for line in result.stdout.decode("utf-8", errors="replace").splitlines():
					if re.search(r"[0-9]+\.[0-9]+", line):
						version = line.strip()
						break

		if version is None and package:
			version = get_package_version(package)

		if version is None:
			return usable, f"{label}: installed at {tool_path} (version unknown)"

		return usable, f"{label}: {version} [{tool_path}]"

	def report_environment(stage):
		"""
		Log the versions of everything this extension's scrapers depend on

		migrate.py captures this output, so it ends up in 4CAT's restart log.
		That makes it possible to see which browser stack a 4CAT server is
		actually running from the web interface, without shell access.

		:param str stage:  Short description of when this report was made
		"""
		print("")
		print(f"--- web studies extension environment ({stage}) ---")
		for tool, label, version_command, package in (
			("firefox", "Firefox", ["firefox", "--version"], "firefox"),
			("geckodriver", "Geckodriver", ["geckodriver", "--version"], None),
			("Xvfb", "Xvfb", None, "xvfb"),
		):
			print("  " + get_tool_version(tool, label, version_command, package)[1])

		try:
			import selenium
			print(f"  Selenium (Python package): {selenium.__version__}")
		except Exception as e:
			print(f"  Selenium (Python package): not available ({e})")

		# Selenium needs to create a temporary browser profile per job; when it
		# cannot, it falls back to a private browsing window, and Firefox then
		# starts on a privileged page where WebDriver cannot run scripts. Check
		# the directory those profiles are created in, so that failure mode is
		# visible here instead of only as a crashed processor.
		try:
			data_path = str(config.get("PATH_DATA"))
			probe = os.path.join(data_path, f".selenium_profile_write_test_{os.getpid()}")
			try:
				os.makedirs(probe)
				os.rmdir(probe)
				print(f"  Browser profile directory: writable ({data_path})")
			except Exception as e:
				print(f"  Browser profile directory: NOT WRITABLE ({data_path}): {e}")
				print("    Selenium cannot create temporary browser profiles there; fix the")
				print("    permissions of that directory, or set selenium.firefox_profile_path.")
		except Exception as e:
			print(f"  Browser profile directory: could not be determined ({e})")

		# the Selenium settings that are actually in effect
		try:
			config.with_db()
			for setting in ("selenium.browser", "selenium.selenium_executable_path",
							"selenium.firefox_binary_path", "selenium.firefox_profile_path",
							"selenium.use_virtual_display"):
				print(f"  {setting}: {config.get(setting, None)!r}")
		except Exception as e:
			print(f"  4CAT Selenium settings: could not be read ({e})")

		print(f"--- end environment ({stage}) ---")
		print("")

	if args.component == "frontend":
		# Frontend still needs packages though only to import modules successfully
		if not args.no_pip:
			try:
				import selenium
			except ImportError:
				pip_install()
				print("Installed required packages for extension.")
				exit(0)
		print("4CAT frontend component selected. No installation required.")
		exit(0)
	elif args.component not in ["backend", "both"]:
		print("Invalid component selected. Exiting.")
		exit(1)

	# Check for Linux OS
	if sys.platform != "linux":
		print("This installation is only for Linux OS\nPlease download Firefox and Geckodriver manually.")
		exit(1)
	# Ensure running with root privileges and that APT is available for backend installs
	if args.component in ["backend", "both"]:
		# Require root (Linux only)
		try:
			is_root = (os.geteuid() == 0)
		except AttributeError:
			is_root = False
		if not is_root:
			print("This installer must be run with root privileges (sudo). Please re-run as root or with sudo.")
			exit(1)
		# Check for apt availability
		if shutil.which("apt-get") is None and shutil.which("apt") is None:
			print("APT (apt-get/apt) not found. This installer requires apt on Debian-based systems.")
			print("Please install Firefox and geckodriver manually following Mozilla's instructions: https://packages.mozilla.org/")
			exit(1)

	# Always report what is installed, so the versions in use are visible in
	# 4CAT's restart log even when this installer has nothing left to do
	report_environment("before installation")

	firefox_installed = False
	geckodriver_installed = False
	xvfb_installed = False
	if not args.force:
		# Check if Firefox, Geckodriver, and Xvfb are already installed
		print("Checking if Firefox, Geckodriver, and Xvfb are already installed")
		firefox_installed = get_tool_version("firefox", "Firefox", ["firefox", "--version"])[0]
		geckodriver_installed = get_tool_version("geckodriver", "Geckodriver", ["geckodriver", "--version"])[0]
		xvfb_installed = shutil.which("Xvfb") is not None

	if firefox_installed and geckodriver_installed and xvfb_installed:
		print("Firefox, Geckodriver, and Xvfb already installed. No action required.")
		print("Run this script with --force to reinstall them at their latest versions.")
		exit(0)

	# Install additional packages (including fonts and shaping libraries for wide script coverage)
	print("Ensuring required packages are installed")
	PACKAGES = "wget bzip2 libgtk-3-0 libasound2 libdbus-glib-1-2 libx11-xcb1 libxtst6 fontconfig libfreetype6 libharfbuzz0b libpango-1.0-0 fonts-noto-cjk fonts-noto-color-emoji fonts-nanum ttf-wqy-zenhei fonts-dejavu-core fonts-liberation"
	install_apt_packages(PACKAGES, required=True)
	print(f"Installed packages: {PACKAGES}")
	# Rebuild font cache so newly installed fonts are immediately available to Firefox
	try:
		run_command("fc-cache -f -v", "Error rebuilding font cache")
		print("Font cache rebuilt")
	except Exception:
		# continue even if fc-cache fails
		print("Warning: Could not rebuild font cache automatically; you may need to run `fc-cache -f -v` manually.")

	# Attempt to install optional Xvfb (non-fatal if it fails)
	xvfb_available = shutil.which("Xvfb") is not None
	if xvfb_available:
		print("Xvfb is already installed")
	else:
		print("Attempting to install optional package: xvfb")
		if install_apt_packages("xvfb", required=False):
			xvfb_available = shutil.which("Xvfb") is not None
		else:
			xvfb_available = False

	if xvfb_available:
		print("Xvfb is available; virtual display support can be enabled")
	else:
		print("Xvfb is not available; Selenium will use headless mode unless Xvfb is installed later")

	# Identify latest geckodriver
	if not geckodriver_installed:
		print("Identifying latest geckodriver")
		command = "curl -i https://github.com/mozilla/geckodriver/releases/latest"
		geckodriver_github_page = run_command(command, "Error identifying latest geckodriver (curl)")

		match = re.search("v[0-9]+.[0-9]+.[0-9]+", str(geckodriver_github_page.stdout))
		if match:
			GECKODRIVER_VERSION = match.group()
		else:
			print("Error identifying latest geckodriver (regex)")
			exit(1)

		# Download and set up geckodriver
		print(f'Installing geckodriver version {GECKODRIVER_VERSION}')
		command = f"wget https://github.com/mozilla/geckodriver/releases/download/{GECKODRIVER_VERSION}/geckodriver-{GECKODRIVER_VERSION}-linux64.tar.gz"
		run_command(command, "Error downloading geckodriver")

		command = f"tar -zxf geckodriver-{GECKODRIVER_VERSION}-linux64.tar.gz -C /usr/local/bin"
		run_command(command, "Error unziping geckodriver")

		command = "chmod +x /usr/local/bin/geckodriver"
		run_command(command, "Error changing ownership of geckodriver")

		command = f"rm geckodriver-{GECKODRIVER_VERSION}-linux64.tar.gz"
		run_command(command, "Error removing temp download files")

	# Install latest firefox via Mozilla APT repository (Debian-based recommended method)
	# See: https://packages.mozilla.org/ for the official instructions and signing key
	if not firefox_installed:
		print("Installing the latest version of Firefox")
		# https://support.mozilla.org/en-US/kb/install-firefox-linux
		command = "apt-get purge -y firefox"
		run_command(command, "Error removing existing firefox")

		# Ensure the apt keyrings directory exists
		keyrings_dir = "/etc/apt/keyrings"
		try:
			os.makedirs(keyrings_dir, mode=0o755, exist_ok=True)
		except Exception as e:
			print(f"Warning: Could not create {keyrings_dir}: {e}")

		# Import Mozilla APT repository signing key
		key_url = "https://packages.mozilla.org/apt/repo-signing-key.gpg"
		key_path = os.path.join(keyrings_dir, "packages.mozilla.org.asc")
		try:
			with urllib.request.urlopen(key_url) as resp:
				key_data = resp.read()
			with open(key_path, "wb") as kf:
				kf.write(key_data)
			print(f"Imported Mozilla APT repository signing key to {key_path}")
		except Exception as e:
			print(f"Error importing Mozilla signing key: {e}")
			exit(1)

		# Add Mozilla APT repository (both modern .sources and legacy .list for compatibility)
		mozilla_sources = "/etc/apt/sources.list.d/mozilla.sources"
		mozilla_list = "/etc/apt/sources.list.d/mozilla.list"
		try:
			sources_content = (
				"Types: deb\n"
				"URIs: https://packages.mozilla.org/apt\n"
				"Suites: mozilla\n"
				"Components: main\n"
				"Signed-By: /etc/apt/keyrings/packages.mozilla.org.asc\n"
			)
			with open(mozilla_sources, "w") as sf:
				sf.write(sources_content)
			print(f"Wrote {mozilla_sources}")
		except Exception as e:
			print(f"Warning: Could not write {mozilla_sources}: {e}")

		try:
			deb_line = "deb [signed-by=/etc/apt/keyrings/packages.mozilla.org.asc] https://packages.mozilla.org/apt mozilla main\n"
			existing = ""
			if os.path.exists(mozilla_list):
				with open(mozilla_list, "r", encoding="utf-8") as lf:
					existing = lf.read()
			if deb_line.strip() not in existing:
				with open(mozilla_list, "a", encoding="utf-8") as lf:
					lf.write(deb_line)
			print(f"Wrote {mozilla_list}")
		except Exception as e:
			print(f"Warning: Could not write {mozilla_list}: {e}")

		# Prioritize packages from Mozilla repo
		try:
			pref_path = "/etc/apt/preferences.d/mozilla"
			pref_content = (
				"Package: *\n"
				"Pin: origin packages.mozilla.org\n"
				"Pin-Priority: 1000\n"
			)
			with open(pref_path, "w", encoding="utf-8") as pf:
				pf.write(pref_content)
			print(f"Wrote {pref_path}")
		except Exception as e:
			print(f"Warning: Could not write apt preferences: {e}")

		# Update and install firefox
		print("Updating apt package list and installing firefox")
		run_command("apt-get update", "Error updating package list")
		run_command("apt-get install -y firefox", "Error installing firefox")

	if not args.no_pip:
		pip_install()

	config.with_db()
	config.set('selenium.selenium_executable_path', "/usr/local/bin/geckodriver")
	config.set('selenium.browser', 'firefox')
	config.set('selenium.use_virtual_display', bool(xvfb_available))
	print("Firefox and Geckodriver installation complete")
	report_environment("after installation")
	exit(0)
