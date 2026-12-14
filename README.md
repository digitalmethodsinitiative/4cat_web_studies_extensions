# Web Studies a 4CAT Extension
Web Studies is a companion extension to the [4CAT Capture and Analysis Toolkit](https://github.com/digitalmethodsinitiative/4cat?tab=readme-ov-file#-4cat-capture-and-analysis-toolkit). It add functionality to 4CAT by utilizing [Selenium](https://www.selenium.dev/) along with a [Firefox browser](https://www.mozilla.org/en-US/firefox/) to collect data from web sources.

# Features
## New datasources
### General web studies
- Selenium URL Collector
  - Collect HTML, text, and links from a list of URLs
- Web Archive Collector
  - Use [Web Archive's Wayback Machine](https://web.archive.org/) to collect archives of a URL over time
- Screenshot Generator
  - Take screenshots of web pages
### App store studies
- Apple Store
  - Collect data on [Apple's](https://www.apple.com) apps
- Google Store
  - Collect data on [Google's](https://play.google.com/store/apps) apps
### Cloud app store studies
-  Microsoft Azure App Store
   - Collect data on [Microsoft Azure](https://azuremarketplace.microsoft.com/en-US/) applications
-  Amazon Web Services (AWS) Marketplace
   - Collect data on [AWS](https://azuremarketplace.microsoft.com/en-US/) applications

## New analysis processors
- Take screenshots of any column containing URLs
- Detect trackers
  - Provide a list of various source code to search for in collected HTML
 
# Installation
These extensions are designed to work with [4CAT v1.58](https://github.com/digitalmethodsinitiative/4cat/releases/tag/v1.58) or later.

For instructions on adding the "I do not care about cookies" browser extension, [see below](https://github.com/digitalmethodsinitiative/4cat_web_studies_extensions/blob/main/README.md#browser-extensions).
## 4CAT UI
First you need to ensure that you are able to manage extensions. In `Control Panel` -> `Settings` under `User privileges` check that "Can manager extensions" is turned on for your user (i.e. view settings for `user:your-username`). 
1. Navigate to `Control Panel` -> `Extensions`
2. Go to the "Install new extension" section and copy this repo's URL (https://github.com/digitalmethodsinitiative/4cat_web_studies_extensions)
3. Click "Install"
4. After 4CAT has installed and restarted, you should see "DMI 4CAT Web Studies Extensions" enabled in `Control Panel` -> `Settings` under `Extensions`. You can also enable the new datasources in `Control Panel` -> `Settings` section `Data sources`. Enabling and disabling data sources requires an additional restart.
  
## Browser extensions
Some datasources/processors can make use of a [Firefox extension that removes cookies](https://addons.mozilla.org/en-US/firefox/addon/istilldontcareaboutcookies/). To install:
### Docker
1. `docker exec 4cat_backend wget https://addons.mozilla.org/firefox/downloads/file/4216095/istilldontcareaboutcookies-1.1.4.xpi` # you can find the most recent version at the above link
2. Enable the extension in the 4CAT Control Panel
  - Control Panel -> Settings -> selenium
  - Update "Firefox Extensions" by adding the filename to the path section
    - e.g. `{"i_dont_care_about_cookies": {"path": "istilldontcareaboutcookies-1.1.4.xpi", "always_enabled": false}}`

